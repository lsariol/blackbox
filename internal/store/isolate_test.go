package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// refusedFields is JSON Postgres's jsonb can't store: the NUL escape.
const refusedFields = `{"name":"a\u0000b"}`

// fieldBatch is n records with fields, the ones at refuse holding fields Postgres refuses.
func fieldBatch(tr Tracked, n int, refuse ...int) Batch {
	b := Batch{Checkpoints: map[int32]int64{tr.ID: day.Add(time.Hour).UnixNano()}}
	for i := range n {
		b.Records = append(b.Records, Record{
			ContainerID: tr.ID, Time: day.Add(time.Duration(i) * time.Millisecond), Message: fmt.Sprintf("line %d", i),
			Attrs: fmt.Appendf(nil, `{"n":%d}`, i),
		})
	}
	for _, i := range refuse {
		b.Records[i].Attrs = []byte(refusedFields)
	}
	return b
}

func TestOnlyRecordsWithRefusedFieldsLoseThem(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	fresh(t)
	before := position(t, r)
	_, start := readAll(t, r, before, 1)
	tr := add(t, s, "lys", "lys", "lys", "v1")

	b := fieldBatch(tr, 500, 100, 401)
	if err := s.Save(ctx, b, day); !IsBadData(err) {
		t.Fatalf("Save should refuse the batch: %v", err)
	}
	rep, err := s.SaveIsolated(ctx, b, day)
	if err != nil {
		t.Fatal(err)
	}
	if rep != (SaveReport{FieldsDropped: 2}) {
		t.Errorf("report = %+v, want 2 lines without fields", rep)
	}
	if string(b.Records[100].Attrs) != refusedFields || b.Records[100].AttrsDropped {
		t.Error("the caller's batch was changed")
	}

	rows, page := readAll(t, r, before, 1000)
	if len(rows) != 500 {
		t.Fatalf("saved %d records, want 500 with none twice", len(rows))
	}
	for i, row := range rows {
		if row.Message != fmt.Sprintf("line %d", i) {
			t.Fatalf("record %d is %q: the order changed", i, row.Message)
		}
		lost := i == 100 || i == 401
		if row.AttrsDropped != lost || (row.Attrs == nil) != lost {
			t.Errorf("%q: attrs %s, dropped %v", row.Message, row.Attrs, row.AttrsDropped)
		}
		if i > 0 && row.ID <= rows[i-1].ID {
			t.Errorf("ids out of order at %d", i)
		}
	}
	if page.State.AttrsDropped != start.State.AttrsDropped+2 {
		t.Errorf("counter = %d, was %d", page.State.AttrsDropped, start.State.AttrsDropped)
	}
	list, _ := s.Tracked(ctx)
	if list[0].Checkpoint != day.Add(time.Hour).UnixNano() {
		t.Error("the checkpoint didn't move with the records")
	}
}

// refusedGaps lists the record_refused gaps.
func refusedGaps(t *testing.T, r *Store) []GapRow {
	t.Helper()
	all, err := r.Gaps(context.Background(), day.Add(-time.Hour), day.Add(48*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	var out []GapRow
	for _, g := range all {
		if g.Kind == GapRecordRefused {
			out = append(out, g)
		}
	}
	return out
}

// nothingSaved checks that the feed, the gaps and the checkpoint are where they were.
func nothingSaved(t *testing.T, s, r *Store, before FeedRequest, checkpoint time.Time, gaps int) {
	t.Helper()
	if rows, _ := readAll(t, r, before, 1000); len(rows) != 0 {
		t.Errorf("%d records were kept", len(rows))
	}
	if n := len(refusedGaps(t, r)); n != gaps {
		t.Errorf("%d record_refused gaps, want %d", n, gaps)
	}
	list, _ := s.Tracked(context.Background())
	if list[0].Checkpoint != checkpoint.UnixNano() {
		t.Error("the checkpoint moved without its records")
	}
}

func TestAPoisonLineIsLeftOutAsAGap(t *testing.T) {
	s := open(t)
	r := reader(t)
	ctx := context.Background()
	fresh(t)
	before := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")

	// 10 loses only its fields; 20 is refused with or without them; 30 has none to lose.
	b := fieldBatch(tr, 50, 10)
	b.Records[20].Message = "secret=[redacted] a\x00b"
	b.Records[30].Attrs, b.Records[30].Message = nil, "c\x00"
	if err := s.Save(ctx, b, day); !IsBadData(err) {
		t.Fatalf("Save should refuse the batch: %v", err)
	}
	rep, err := s.SaveIsolated(ctx, b, day)
	if err != nil {
		t.Fatal(err)
	}
	if rep != (SaveReport{FieldsDropped: 1, Refused: 2}) {
		t.Errorf("report = %+v", rep)
	}

	rows, page := readAll(t, r, before, 1000)
	var want []string
	for i := range 50 {
		if i != 20 && i != 30 {
			want = append(want, fmt.Sprintf("line %d", i))
		}
	}
	if messages(rows) != strings.Join(want, ",") {
		t.Fatalf("saved %q", messages(rows))
	}
	for _, row := range rows {
		if lost := row.Message == "line 10"; row.AttrsDropped != lost || (row.Attrs == nil) != lost {
			t.Errorf("%q: attrs %s, dropped %v", row.Message, row.Attrs, row.AttrsDropped)
		}
	}

	gaps := refusedGaps(t, r)
	if len(gaps) != 2 {
		t.Fatalf("gaps = %+v", gaps)
	}
	for _, g := range gaps {
		at := g.From
		if g.Container != "lys" || !g.To.Equal(at) || !(at.Equal(b.Records[20].Time) || at.Equal(b.Records[30].Time)) {
			t.Errorf("gap %+v", g)
		}
		if !strings.Contains(g.Detail, "22021") || strings.Contains(g.Detail, "secret") {
			t.Errorf("detail %q: Postgres's code, never the line", g.Detail)
		}
	}
	if page.State.Refused != 2 || page.State.RefusedAt == nil {
		t.Errorf("counter = %+v", page.State)
	}
	st, err := r.ReadStatus(ctx, day)
	if err != nil || st.Refused24h != 2 || st.Feed.Refused != 2 {
		t.Errorf("status = %d, %+v, %v", st.Refused24h, st.Feed, err)
	}
	list, _ := s.Tracked(ctx)
	if list[0].Checkpoint != day.Add(time.Hour).UnixNano() {
		t.Error("the checkpoint must move past the poison lines with the batch")
	}

	// Collection carries on.
	write(t, s, tr, day.Add(2*time.Hour), 20, "next")
	if rows, _ := readAll(t, r, next(page), 10); messages(rows) != "next" {
		t.Errorf("after: %q", messages(rows))
	}
}

func TestAnErrorThatIsNotAboutDataSavesNothing(t *testing.T) {
	s := open(t)
	r := reader(t)
	fresh(t)
	before := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")

	// The refused fields make it split the batch; the unknown container then fails a part.
	b := fieldBatch(tr, 50, 5)
	b.Records[40].ContainerID = tr.ID + 1000
	_, err := s.SaveIsolated(context.Background(), b, day)
	if err == nil || IsBadData(err) {
		t.Fatalf("err = %v, want a database error that isn't bad data", err)
	}
	nothingSaved(t, s, r, before, day, 0)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.SaveIsolated(ctx, fieldBatch(tr, 50, 5), day); err == nil || IsBadData(err) {
		t.Fatalf("cancelled: err = %v", err)
	}
	nothingSaved(t, s, r, before, day, 0)
}

// TestOnlyALoneLineIsLeftOut makes Postgres refuse one line, then every line, then the app's inserts.
func TestOnlyALoneLineIsLeftOut(t *testing.T) {
	const name = "blackbox_refusal_test"
	scratchDatabase(t, name)
	ctx := context.Background()
	if err := migrateTo(ctx, inDatabase(t, migratorURL, name), 0, quiet); err != nil {
		t.Fatal(err)
	}
	s, r := stores(t, name)
	defer s.Close()
	defer r.Close()
	admin, err := pgx.Connect(ctx, inDatabase(t, adminURL, name))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	refuse := func(body string) {
		t.Helper()
		_, err := admin.Exec(ctx, `CREATE OR REPLACE FUNCTION blackbox.test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN `+body+` RETURN NEW; END $$;
			CREATE OR REPLACE TRIGGER test_refuse BEFORE INSERT ON blackbox.records FOR EACH ROW EXECUTE FUNCTION blackbox.test_refuse()`)
		if err != nil {
			t.Fatal(err)
		}
	}
	tr := add(t, s, "lys", "lys", "lys", "v1")
	plain := func(at time.Duration, messages ...string) Batch {
		b := Batch{Checkpoints: map[int32]int64{tr.ID: day.Add(at).UnixNano()}}
		for i, m := range messages {
			b.Records = append(b.Records, Record{ContainerID: tr.ID, Time: day.Add(time.Duration(i) * time.Second), Message: m})
		}
		return b
	}

	// One value over a limit, as a too-large index entry would be.
	refuse(`IF NEW.message = 'too big' THEN RAISE EXCEPTION 'index row size exceeds the maximum' USING ERRCODE = '54000'; END IF;`)
	b := plain(time.Hour, "a", "b", "too big", "c")
	if err := s.Save(ctx, b, day); !IsBadData(err) {
		t.Fatalf("54000 is one line's value: %v", err)
	}
	rep, err := s.SaveIsolated(ctx, b, day)
	if err != nil || rep.Refused != 1 {
		t.Fatalf("%+v, %v", rep, err)
	}
	rows, page := readAll(t, r, FeedRequest{}, 100)
	if messages(rows) != "a,b,c" || len(refusedGaps(t, r)) != 1 {
		t.Fatalf("saved %q", messages(rows))
	}

	// Every line refused, as after a broken schema change: nothing is skipped.
	refuse(`RAISE EXCEPTION 'every line' USING ERRCODE = '22023';`)
	b = plain(2*time.Hour, "d", "e")
	if err := s.Save(ctx, b, day); !IsBadData(err) {
		t.Fatalf("Save: %v", err)
	}
	if _, err := s.SaveIsolated(ctx, b, day); err == nil {
		t.Fatal("a refusal of every line must fail the save, not leave lines out")
	}
	nothingSaved(t, s, r, next(page), day.Add(time.Hour), 1)

	// A permission problem isn't about data: the collector retries it as it is.
	if _, err := admin.Exec(ctx, `DROP TRIGGER test_refuse ON blackbox.records; REVOKE INSERT ON blackbox.records FROM blackbox_app`); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, b, day); err == nil || IsBadData(err) {
		t.Fatalf("no permission: %v", err)
	}
	if _, err := s.SaveIsolated(ctx, b, day); err == nil || IsBadData(err) {
		t.Fatalf("no permission, isolating: %v", err)
	}
	nothingSaved(t, s, r, next(page), day.Add(time.Hour), 1)
}
