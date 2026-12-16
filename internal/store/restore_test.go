package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// copyDatabase makes to a copy of from, as restoring a dump of it into a new database would; dropped at the end.
func copyDatabase(t *testing.T, from, to string) {
	t.Helper()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+to+" WITH (FORCE)")
		admin.Close(context.Background())
	})
	for _, sql := range []string{
		"DROP DATABASE IF EXISTS " + to + " WITH (FORCE)",
		"CREATE DATABASE " + to + " TEMPLATE " + from + " OWNER blackbox_owner",
		"REVOKE ALL ON DATABASE " + to + " FROM PUBLIC",
		"GRANT CONNECT ON DATABASE " + to + " TO blackbox_migrator, blackbox_app, blackbox_reader",
	} {
		if _, err := admin.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
}

// stores connects the collector's and the API's roles to a database.
func stores(t *testing.T, name string) (app, reader *Store) {
	t.Helper()
	ctx := context.Background()
	app, err := Connect(ctx, inDatabase(t, appURL, name), "app")
	if err != nil {
		t.Fatal(err)
	}
	reader, err = Connect(ctx, inDatabase(t, readerURL, name), "reader")
	if err != nil {
		app.Close()
		t.Fatal(err)
	}
	return app, reader
}

func conflictCode(err error) string {
	var c *FeedConflict
	if errors.As(err, &c) {
		return c.Code
	}
	return ""
}

// TestARestoredDatabaseRefusesOldCursors restores a backup that's older than a reader's cursor.
func TestARestoredDatabaseRefusesOldCursors(t *testing.T) {
	const live, restored = "blackbox_restore_live", "blackbox_restore_copy"
	scratchDatabase(t, live)
	ctx := context.Background()
	if err := migrateTo(ctx, inDatabase(t, migratorURL, live), 0, quiet); err != nil {
		t.Fatal(err)
	}
	s, r := stores(t, live)
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "one", "two", "three")
	s.Close()
	r.Close()

	// The backup, then two more lines that a reader takes but the backup doesn't have.
	copyDatabase(t, live, restored)
	s, r = stores(t, live)
	write(t, s, tr, day.Add(10*time.Second), 20, "four", "five")
	_, page := readAll(t, r, FeedRequest{}, 100)
	cursor := next(page)
	s.Close()
	r.Close()

	// The restore: the same records, epoch and highwaters, in another database.
	s, r = stores(t, restored)
	defer s.Close()
	defer r.Close()
	for _, req := range []FeedRequest{{Epoch: cursor.Epoch, After: cursor.After, Limit: 10}, {Limit: 10}} {
		if _, err := r.Feed(ctx, req, func(Row) bool { return true }); conflictCode(err) != ConflictRestored {
			t.Errorf("%+v before the first save: %v", req, err)
		}
	}
	st, err := r.ReadStatus(ctx, day)
	if err != nil || !st.Feed.Restored {
		t.Errorf("status = %+v, %v; want restored", st.Feed, err)
	}

	// The collector's next save reuses the ids "four" and "five" had: the old cursor must not skip them.
	write(t, s, tr, day.Add(20*time.Second), 20, "six", "seven", "eight")
	_, err = r.Feed(ctx, FeedRequest{Epoch: cursor.Epoch, After: cursor.After, Limit: 10}, func(Row) bool { return true })
	if conflictCode(err) != ConflictEpoch {
		t.Fatalf("the old cursor after the new epoch: %v", err)
	}
	rows, fresh := readAll(t, r, FeedRequest{}, 100)
	if messages(rows) != "one,two,three,six,seven,eight" {
		t.Errorf("the new epoch reads %q", messages(rows))
	}
	if fresh.State.Epoch == cursor.Epoch || fresh.State.Restored {
		t.Errorf("state = %+v", fresh.State)
	}
	if fresh.State.Evicted < rows[2].ID || fresh.State.Evicted >= rows[3].ID {
		t.Errorf("evicted = %d: the lines between the backup and the restore must count as possibly lost", fresh.State.Evicted)
	}

	// Later saves and a restart of the service keep the epoch.
	write(t, s, tr, day.Add(30*time.Second), 20, "nine")
	if err := migrateTo(ctx, inDatabase(t, migratorURL, restored), 0, quiet); err != nil {
		t.Fatal(err)
	}
	s2, r2 := stores(t, restored)
	defer s2.Close()
	defer r2.Close()
	write(t, s2, tr, day.Add(40*time.Second), 20, "ten")
	rows, again := readAll(t, r2, next(fresh), 100)
	if again.State.Epoch != fresh.State.Epoch || messages(rows) != "nine,ten" {
		t.Errorf("after a restart: epoch %s → %s, read %q", fresh.State.Epoch, again.State.Epoch, messages(rows))
	}
}
