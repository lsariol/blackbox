package store

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// migrator connects as blackbox_migrator, which acts as the owner.
func migrator(t *testing.T) *Store {
	t.Helper()
	m, err := Connect(context.Background(), migratorURL, "BLACKBOX_TEST_DATABASE_MIGRATOR_URL")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

// readAll pages the feed from req to its end, limit records a page.
func readAll(t *testing.T, r *Store, req FeedRequest, limit int) ([]Row, FeedPage) {
	t.Helper()
	req.Limit = limit
	var rows []Row
	for {
		page, err := r.Feed(context.Background(), req, func(row Row) bool {
			rows = append(rows, row)
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
		req.Epoch, req.After = page.State.Epoch, page.Last
		if !page.More {
			return rows, page
		}
	}
}

// fresh starts a new epoch, so a test doesn't depend on what earlier runs did around the triggers.
func fresh(t *testing.T) {
	t.Helper()
	if _, err := migrator(t).pool.Exec(context.Background(), "SELECT blackbox.rotate_feed_epoch()"); err != nil {
		t.Fatal(err)
	}
}

// position is where a reader that has read everything now stands.
func position(t *testing.T, r *Store) FeedRequest {
	t.Helper()
	_, page := readAll(t, r, FeedRequest{}, 1000)
	return FeedRequest{Epoch: page.State.Epoch, After: page.Last}
}

func feedIDs(rows []Row) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out
}

// next is the request after a page.
func next(page FeedPage) FeedRequest {
	return FeedRequest{Epoch: page.State.Epoch, After: page.Last}
}

func TestFeedIsInCommitOrderNotTimeOrder(t *testing.T) {
	s := open(t)
	r := reader(t)
	fresh(t)
	start := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "a", "b")
	write(t, s, tr, day.Add(-20*24*time.Hour), 20, "late and old")
	write(t, s, tr, day.Add(time.Minute), 40, "c")

	rows, page := readAll(t, r, start, 2)
	if got := messages(rows); got != "a,b,late and old,c" {
		t.Fatalf("feed = %q", got)
	}
	if !slices.IsSorted(feedIDs(rows)) {
		t.Errorf("ids out of order: %v", feedIDs(rows))
	}
	if page.Last != page.State.Committed || page.More {
		t.Errorf("last page = %+v", page)
	}
	if page.State.Evicted > start.After {
		t.Errorf("nothing was deleted after the start: %+v", page.State)
	}
	if rows[0].Project != "lys" || rows[0].Container != "lys" || rows[0].Version != "v1" || rows[0].Image != "img" {
		t.Errorf("row = %+v", rows[0])
	}

	// An empty poll keeps the position, and a replay gives the same records again.
	again, empty := readAll(t, r, next(page), 10)
	if len(again) != 0 || empty.Last != page.Last {
		t.Errorf("empty poll = %+v, %v", empty, again)
	}
	replay, _ := readAll(t, r, start, 1000)
	if fmt.Sprint(feedIDs(replay)) != fmt.Sprint(feedIDs(rows)) {
		t.Errorf("replay = %v, first read %v", feedIDs(replay), feedIDs(rows))
	}
}

func TestFeedLimitStopsAPage(t *testing.T) {
	s := open(t)
	r := reader(t)
	fresh(t)
	start := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "a", "b", "c")

	start.Limit = 2
	var got []Row
	page, err := r.Feed(context.Background(), start, func(row Row) bool { got = append(got, row); return true })
	if err != nil {
		t.Fatal(err)
	}
	if messages(got) != "a,b" || !page.More || page.Last != got[1].ID {
		t.Errorf("page = %+v, %q", page, messages(got))
	}
	// A refused row stays for the next read.
	got = nil
	page, err = r.Feed(context.Background(), start, func(row Row) bool {
		if len(got) == 1 {
			return false
		}
		got = append(got, row)
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if messages(got) != "a" || !page.More || page.Last != got[0].ID {
		t.Errorf("page = %+v, %q", page, messages(got))
	}
}

// waitingOnFeedLock waits until some session waits for the feed's advisory lock.
func waitingOnFeedLock(t *testing.T, s *Store) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		err := s.pool.QueryRow(context.Background(), `
			SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
			   AND ((classid::bigint << 32) | objid::bigint) = 7219801262017310`).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no writer is waiting for the feed's lock")
}

func TestWritersTakeTurnsAndReadersNeverSkipAnInFlightWrite(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	fresh(t)
	start := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")

	// A legacy writer, exactly as v0.0.2 saves, holds its ids uncommitted.
	legacy, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Rollback(ctx)
	_, err = legacy.CopyFrom(ctx, pgx.Identifier{"blackbox", "records"},
		[]string{"container_id", "ts", "stream", "level", "format", "message", "attrs", "truncated", "redacted"},
		pgx.CopyFromRows([][]any{{tr.ID, day, int16(1), int16(20), int16(0), "first", nil, false, false}}))
	if err != nil {
		t.Fatal(err)
	}

	// The new writer starts second and must wait: its ids come after the first's.
	saved := make(chan error, 1)
	go func() {
		saved <- s.Save(ctx, Batch{Records: []Record{{ContainerID: tr.ID, Time: day.Add(-time.Hour), Message: "second"}}}, day)
	}()
	waitingOnFeedLock(t, s)

	// Meanwhile the feed has nothing to give and doesn't move past the writes in flight.
	rows, page := readAll(t, r, start, 10)
	if len(rows) != 0 || page.Last != start.After {
		t.Fatalf("while writes are in flight: %+v, %q", page, messages(rows))
	}
	select {
	case err := <-saved:
		t.Fatalf("the second writer didn't wait: %v", err)
	default:
	}

	if err := legacy.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-saved; err != nil {
		t.Fatal(err)
	}
	rows, page = readAll(t, r, next(page), 10)
	if messages(rows) != "first,second" || rows[0].ID >= rows[1].ID {
		t.Fatalf("feed = %q %v", messages(rows), feedIDs(rows))
	}
	if page.State.Evicted > start.After {
		t.Errorf("gap claimed without a deletion: %+v", page.State)
	}
}

func TestFeedPassesRolledBackIDs(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	fresh(t)
	start := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var holes []int64
	rows, err := tx.Query(ctx, `INSERT INTO blackbox.records (container_id, ts, stream, level, format, message)
		SELECT $1, $2, 1, 20, 0, 'never' FROM generate_series(1, 3) RETURNING id`, tr.ID, day)
	if err != nil {
		t.Fatal(err)
	}
	holes, err = pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	write(t, s, tr, day, 20, "kept")

	got, page := readAll(t, r, start, 10)
	if messages(got) != "kept" || got[0].ID <= slices.Max(holes) {
		t.Fatalf("feed = %q %v, holes %v", messages(got), feedIDs(got), holes)
	}
	if page.Last != got[0].ID || page.State.Evicted > start.After {
		t.Errorf("page = %+v: a rollback is not a loss", page)
	}

	// A rollback after the last commit leaves a hole at the end, which an empty page may pass only once committed beyond.
	tx, _ = s.pool.Begin(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO blackbox.records (container_id, ts, stream, level, format, message) VALUES ($1, $2, 1, 20, 0, 'never')`, tr.ID, day); err != nil {
		t.Fatal(err)
	}
	tx.Rollback(ctx)
	_, after := readAll(t, r, next(page), 10)
	if after.Last != page.Last {
		t.Errorf("an empty page moved without a commit: %d → %d", page.Last, after.Last)
	}
}

func TestFeedRefusesIDsOutOfOrder(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "a")
	fresh(t)
	before := position(t, r)

	_, err := s.pool.Exec(ctx, `INSERT INTO blackbox.records (id, container_id, ts, stream, level, format, message)
		OVERRIDING SYSTEM VALUE VALUES (1, $1, $2, 1, 20, 0, 'sneaky')`, tr.ID, day)
	if err == nil || !strings.Contains(err.Error(), "committed highwater") {
		t.Errorf("an id below the highwater: %v", err)
	}
	if IsBadData(err) {
		t.Error("the collector would retry this without fields")
	}
	if _, err := s.pool.Exec(ctx, `UPDATE blackbox.records SET id = DEFAULT`); err == nil {
		t.Error("an id must never change")
	}
	if after := position(t, r); after.After != before.After {
		t.Errorf("the highwater moved: %d → %d", before.After, after.After)
	}
}

func TestRetentionOutOfIDOrderIsAGap(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	now := day.Add(Retention + time.Hour)
	fresh(t)
	start := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")

	// Recent, then a container's old backlog read late, then recent: retention removes the middle.
	write(t, s, tr, now.Add(-time.Hour), 20, "recent 1")
	write(t, s, tr, day.Add(-time.Hour), 20, "old 1", "old 2")
	write(t, s, tr, now.Add(-time.Minute), 20, "recent 2")
	if _, _, err := s.Retain(ctx, now); err != nil {
		t.Fatal(err)
	}

	rows, page := readAll(t, r, start, 10)
	if messages(rows) != "recent 1,recent 2" {
		t.Fatalf("feed = %q", messages(rows))
	}
	first, err := r.Feed(ctx, FeedRequest{Epoch: start.Epoch, After: start.After, Limit: 1}, func(Row) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if first.State.Evicted <= start.After {
		t.Errorf("records after the cursor went unread, so the page must say so: %+v", first.State)
	}
	if page.State.Evicted > page.Last {
		t.Errorf("past the deleted ids, nothing is missing: %+v", page)
	}

	// Deleting what a reader has already read is no gap for it.
	write(t, s, tr, day.Add(-time.Hour), 20, "old 3")
	read, page := readAll(t, r, next(page), 10)
	if messages(read) != "old 3" {
		t.Fatalf("feed = %q", messages(read))
	}
	if _, _, err := s.Retain(ctx, now); err != nil {
		t.Fatal(err)
	}
	_, after := readAll(t, r, next(page), 10)
	if after.State.Evicted > page.Last {
		t.Errorf("evicted %d is behind the reader at %d", after.State.Evicted, page.Last)
	}
	if after.State.Evicted != read[0].ID {
		t.Errorf("evicted = %d, want %d", after.State.Evicted, read[0].ID)
	}
}

func TestSizeCapOutOfIDOrderIsAGap(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	fresh(t)
	start := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "new 1", "new 2")
	write(t, s, tr, day.Add(-24*time.Hour), 20, "older but later")

	if _, err := s.deleteOldest(ctx, 1); err != nil {
		t.Fatal(err)
	}
	rows, _ := readAll(t, r, start, 10)
	if messages(rows) != "new 1,new 2" {
		t.Fatalf("feed = %q", messages(rows))
	}
	_, page := readAll(t, r, start, 1)
	if page.State.Evicted <= rows[1].ID {
		t.Errorf("the size cap removed the newest id: evicted %d, last kept %d", page.State.Evicted, rows[1].ID)
	}
}

func TestEpochRotation(t *testing.T) {
	s := open(t)
	r := reader(t)
	m := migrator(t)
	ctx := context.Background()
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "before")
	old := position(t, r)

	if _, err := s.pool.Exec(ctx, "SELECT blackbox.rotate_feed_epoch()"); err == nil {
		t.Error("the collector's role must not rotate the epoch")
	}
	if _, err := r.pool.Exec(ctx, "SELECT blackbox.rotate_feed_epoch()"); err == nil {
		t.Error("the API's role must not rotate the epoch")
	}
	var fresh string
	if err := m.pool.QueryRow(ctx, "SELECT blackbox.rotate_feed_epoch()::text").Scan(&fresh); err != nil {
		t.Fatal(err)
	}

	_, err := r.Feed(ctx, FeedRequest{Epoch: old.Epoch, After: old.After, Limit: 10}, func(Row) bool { return true })
	var conflict *FeedConflict
	if !errors.As(err, &conflict) || conflict.Code != ConflictEpoch || conflict.State.Epoch != fresh {
		t.Fatalf("old epoch: %v", err)
	}

	// Starting again delivers what's kept, without certifying it; what comes after is complete.
	rows, page := readAll(t, r, FeedRequest{}, 10)
	if messages(rows) != "before" || page.State.Epoch != fresh || page.State.Evicted < rows[0].ID {
		t.Fatalf("rebootstrap = %q, %+v", messages(rows), page.State)
	}
	write(t, s, tr, day.Add(time.Second), 20, "after")
	rows, page2 := readAll(t, r, next(page), 10)
	if messages(rows) != "after" || page2.State.Evicted > page.Last {
		t.Errorf("after rotation = %q, %+v", messages(rows), page2.State)
	}

	_, err = r.Feed(ctx, FeedRequest{Epoch: fresh, After: page2.Last + 100, Limit: 10}, func(Row) bool { return true })
	if !errors.As(err, &conflict) || conflict.Code != ConflictAhead {
		t.Errorf("a cursor ahead of the database: %v", err)
	}
}

func TestTruncateAndRestartedIDsAreCaught(t *testing.T) {
	s := open(t)
	r := reader(t)
	m := migrator(t)
	ctx := context.Background()
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "a")
	at := position(t, r)

	if _, err := m.pool.Exec(ctx, "TRUNCATE blackbox.records RESTART IDENTITY"); err != nil {
		t.Fatal(err)
	}
	_, page := readAll(t, r, FeedRequest{}, 10)
	if page.State.Evicted < at.After {
		t.Errorf("a truncate must count as evicting everything: %+v", page.State)
	}
	// Restarted ids would repeat positions readers have passed, so the writes stop until a new epoch.
	err := s.Save(ctx, Batch{Records: []Record{{ContainerID: tr.ID, Time: day, Message: "b"}}}, day)
	if err == nil || !strings.Contains(err.Error(), "rotate_feed_epoch") {
		t.Fatalf("save after a sequence reset: %v", err)
	}
	if _, err := m.pool.Exec(ctx, "SELECT blackbox.rotate_feed_epoch()"); err != nil {
		t.Fatal(err)
	}
	write(t, s, tr, day, 20, "b")
	rows, _ := readAll(t, r, FeedRequest{}, 10)
	if messages(rows) != "b" {
		t.Errorf("after the new epoch: %q", messages(rows))
	}
	// Leave the sequence ahead of every earlier test's ids.
	if _, err := m.pool.Exec(ctx, "SELECT setval(pg_get_serial_sequence('blackbox.records', 'id'), $1)", at.After+1000); err != nil {
		t.Fatal(err)
	}
	if _, err := m.pool.Exec(ctx, "SELECT blackbox.rotate_feed_epoch()"); err != nil {
		t.Fatal(err)
	}
}

func TestAttrsDroppedIsCountedAndShown(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	fresh(t)
	before := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")
	_, start := readAll(t, r, before, 1)

	b := Batch{Records: []Record{
		{ContainerID: tr.ID, Time: day, Message: "lost its fields", AttrsDropped: true},
		{ContainerID: tr.ID, Time: day, Message: "never had any"},
		{ContainerID: tr.ID, Time: day, Message: "kept", Attrs: []byte(`{"ip":"192.0.2.4","n":3}`)},
	}}
	if err := s.Save(ctx, b, day); err != nil {
		t.Fatal(err)
	}
	rows, page := readAll(t, r, before, 10)
	if len(rows) != 3 || !rows[0].AttrsDropped || rows[1].AttrsDropped || rows[2].AttrsDropped || string(rows[2].Attrs) != `{"n": 3, "ip": "192.0.2.4"}` {
		t.Fatalf("rows = %+v", rows)
	}
	if page.State.AttrsDropped != start.State.AttrsDropped+1 || page.State.AttrsDroppedAt == nil {
		t.Errorf("counter = %+v, was %+v", page.State, start.State)
	}
	st, err := r.ReadStatus(ctx, day)
	if err != nil {
		t.Fatal(err)
	}
	if st.AttrsDropped24h != 1 || st.Feed.Epoch != page.State.Epoch || st.Feed.AttrsDropped != page.State.AttrsDropped {
		t.Errorf("status = %+v", st)
	}

	// Postgres's own refusal, which makes the collector save without fields.
	bad := Batch{Records: []Record{{ContainerID: tr.ID, Time: day, Message: "x", Attrs: []byte(`{"name":"a\u0000b"}`)}}}
	if err := s.Save(ctx, bad, day); !IsBadData(err) {
		t.Errorf("a NUL escape: %v", err)
	}
}

func TestFeedQueryUsesThePrimaryKey(t *testing.T) {
	s := open(t)
	m := migrator(t)
	ctx := context.Background()
	tr := add(t, s, "lys", "lys", "lys", "v1")
	for i := range 20 {
		if err := s.Save(ctx, benchBatch(tr, day.Add(time.Duration(i)*time.Minute), 1000), day); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.pool.Exec(ctx, "ANALYZE blackbox.records"); err != nil {
		t.Fatal(err)
	}
	var low int64
	s.pool.QueryRow(ctx, "SELECT MIN(id) FROM blackbox.records").Scan(&low)
	rows, err := s.pool.Query(ctx, fmt.Sprintf("EXPLAIN SELECT "+rowColumns+`, r.attrs_dropped FROM blackbox.records r
		JOIN blackbox.containers c ON c.id = r.container_id
		WHERE r.id > %d AND r.id <= %d ORDER BY r.id LIMIT 1001`, low+5000, low+19000))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Join(plan, "\n")
	if !strings.Contains(text, "records_pkey") || strings.Contains(text, "Seq Scan on records") || strings.Contains(text, "Sort") {
		t.Errorf("the feed should walk the primary key:\n%s", text)
	}
}

// TestFeedUnderLoad races writers, an old-style writer that rolls back, retention and readers, then checks every reader.
func TestFeedUnderLoad(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	legacyStore, err := Connect(ctx, appURL, "BLACKBOX_TEST_DATABASE_URL")
	if err != nil {
		t.Fatal(err)
	}
	defer legacyStore.Close()
	fresh(t)
	start := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")
	now := time.Now().UTC()
	recent, old := now.Add(-time.Hour), now.Add(-Retention-time.Hour)

	var (
		mu         sync.Mutex
		saved      = map[string]bool{} // the new writer's messages, all recent
		legacyKept = map[int64]bool{}  // the legacy writer's ids; true when old
		rolledBack = map[int64]bool{}
		stop       atomic.Bool
		writers    sync.WaitGroup
	)
	writers.Add(3)
	go func() { // the collector's Save
		defer writers.Done()
		rng := rand.New(rand.NewPCG(1, 2))
		for k := 0; !stop.Load(); k++ {
			var b Batch
			for i := range 1 + rng.IntN(20) {
				b.Records = append(b.Records, Record{ContainerID: tr.ID, Time: recent.Add(time.Duration(k) * time.Millisecond), Message: fmt.Sprintf("s-%d-%d", k, i)})
			}
			if err := s.Save(ctx, b, now); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			for _, rec := range b.Records {
				saved[rec.Message] = true
			}
			mu.Unlock()
		}
	}()
	go func() { // a v0.0.2-style writer: several statements a transaction, some rolled back
		defer writers.Done()
		rng := rand.New(rand.NewPCG(3, 4))
		for k := 0; !stop.Load(); k++ {
			tx, err := legacyStore.pool.Begin(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			got := map[int64]bool{}
			for range 1 + rng.IntN(3) {
				var times []time.Time
				var msgs []string
				for i := range 1 + rng.IntN(5) {
					at := recent
					if rng.IntN(2) == 0 {
						at = old
					}
					times, msgs = append(times, at), append(msgs, fmt.Sprintf("l-%d-%d", k, i))
				}
				rows, err := tx.Query(ctx, `INSERT INTO blackbox.records (container_id, ts, stream, level, format, message)
					SELECT $1, t, 1, 20, 0, m FROM unnest($2::timestamptz[], $3::text[]) AS u(t, m) RETURNING id, ts < $4`,
					tr.ID, times, msgs, now.Add(-Retention))
				if err != nil {
					t.Error(err)
					return
				}
				var id int64
				var isOld bool
				if _, err := pgx.ForEachRow(rows, []any{&id, &isOld}, func() error { got[id] = isOld; return nil }); err != nil {
					t.Error(err)
					return
				}
			}
			mu.Lock()
			if rng.IntN(4) == 0 {
				tx.Rollback(ctx)
				for id := range got {
					rolledBack[id] = true
				}
			} else if err := tx.Commit(ctx); err != nil {
				t.Error(err)
			} else {
				for id, isOld := range got {
					legacyKept[id] = isOld
				}
			}
			mu.Unlock()
		}
	}()
	go func() { // retention, which deletes the old lines out of id order
		defer writers.Done()
		for !stop.Load() {
			if _, _, err := s.Retain(ctx, now); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(3 * time.Millisecond)
		}
	}()

	type pageSeen struct {
		after, last int64
		gap         bool
	}
	type readerLog struct {
		ids   []int64
		msgs  map[int64]string
		pages []pageSeen
	}
	logs := make([]*readerLog, 3)
	var readers sync.WaitGroup
	var writersDone atomic.Bool
	for i := range logs {
		logs[i] = &readerLog{msgs: map[int64]string{}}
		readers.Add(1)
		go func(l *readerLog, seed uint64) {
			defer readers.Done()
			rng := rand.New(rand.NewPCG(seed, 9))
			req := start
			for {
				done := writersDone.Load()
				req.Limit = 1 + rng.IntN(13)
				page, err := r.Feed(ctx, req, func(row Row) bool {
					l.ids = append(l.ids, row.ID)
					l.msgs[row.ID] = row.Message
					return true
				})
				if err != nil {
					t.Error(err)
					return
				}
				l.pages = append(l.pages, pageSeen{after: req.After, last: page.Last, gap: page.State.Evicted > req.After})
				req = FeedRequest{Epoch: page.State.Epoch, After: page.Last}
				if done && !page.More {
					return
				}
			}
		}(logs[i], uint64(i+10))
	}

	time.Sleep(1500 * time.Millisecond)
	stop.Store(true)
	writers.Wait()
	if _, _, err := s.Retain(ctx, now); err != nil {
		t.Fatal(err)
	}
	writersDone.Store(true)
	readers.Wait()
	final := position(t, r)

	if len(saved) == 0 || len(legacyKept) == 0 || len(rolledBack) == 0 {
		t.Fatalf("the load didn't exercise every case: %d saved, %d legacy, %d rolled back", len(saved), len(legacyKept), len(rolledBack))
	}
	oldCount := 0
	for _, isOld := range legacyKept {
		if isOld {
			oldCount++
		}
	}
	t.Logf("%d new lines, %d legacy (%d old), %d rolled back; readers saw %d, %d, %d pages",
		len(saved), len(legacyKept), oldCount, len(rolledBack), len(logs[0].pages), len(logs[1].pages), len(logs[2].pages))

	for n, l := range logs {
		if !slices.IsSorted(l.ids) || len(slices.Compact(slices.Clone(l.ids))) != len(l.ids) {
			t.Errorf("reader %d: ids out of order or repeated", n)
		}
		for i, p := range l.pages {
			if i > 0 && p.after != l.pages[i-1].last {
				t.Fatalf("reader %d: page %d starts at %d, not where the last ended (%d)", n, i, p.after, l.pages[i-1].last)
			}
		}
		if got := l.pages[len(l.pages)-1].last; got != final.After {
			t.Errorf("reader %d ended at %d, the highwater is %d", n, got, final.After)
		}
		delivered := map[string]bool{}
		for _, id := range l.ids {
			delivered[l.msgs[id]] = true
			if rolledBack[id] {
				t.Errorf("reader %d got rolled-back id %d", n, id)
			}
		}
		for msg := range saved {
			if !delivered[msg] {
				t.Errorf("reader %d never got %q, which is never deleted", n, msg)
			}
		}
		got := map[int64]bool{}
		for _, id := range l.ids {
			got[id] = true
		}
		missedOld := 0
		for id, isOld := range legacyKept {
			if got[id] {
				continue
			}
			if !isOld {
				t.Errorf("reader %d never got recent id %d", n, id)
				continue
			}
			missedOld++
			// The page that passed it must have said a gap was possible.
			i, _ := slices.BinarySearchFunc(l.pages, id, func(p pageSeen, id int64) int {
				switch {
				case p.last < id:
					return -1
				case p.after >= id:
					return 1
				}
				return 0
			})
			if i >= len(l.pages) || l.pages[i].after >= id || l.pages[i].last < id || !l.pages[i].gap {
				t.Errorf("reader %d missed deleted id %d on a page that claimed completeness", n, id)
			}
		}
		t.Logf("reader %d: %d records, missed %d deleted before it got to them", n, len(l.ids), missedOld)
	}
}
