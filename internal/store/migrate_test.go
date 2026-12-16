package store

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var adminURL = os.Getenv("BLACKBOX_TEST_DATABASE_ADMIN_URL")

// inDatabase is connString pointed at another database.
func inDatabase(t *testing.T, connString, name string) string {
	t.Helper()
	u, err := url.Parse(connString)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

// scratchDatabase makes an empty database with Blackbox's roles, dropped at the end.
func scratchDatabase(t *testing.T, name string) {
	t.Helper()
	if adminURL == "" || migratorURL == "" || appURL == "" || readerURL == "" {
		t.Skip("no test database: run scripts/test-db.sh up, then eval \"$(scripts/test-db.sh env)\"")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
		admin.Close(context.Background())
	})
	for _, sql := range []string{
		"DROP DATABASE IF EXISTS " + name + " WITH (FORCE)",
		"CREATE DATABASE " + name + " OWNER blackbox_owner",
		"REVOKE ALL ON DATABASE " + name + " FROM PUBLIC",
		"GRANT CONNECT ON DATABASE " + name + " TO blackbox_migrator, blackbox_app, blackbox_reader",
	} {
		if _, err := admin.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
}

// TestFeedMigrationOnALiveDatabase upgrades a v0.0.2 database while its collector is mid-save.
func TestFeedMigrationOnALiveDatabase(t *testing.T) {
	const name = "blackbox_migration_test"
	scratchDatabase(t, name)
	ctx := context.Background()
	mURL, aURL, rURL := inDatabase(t, migratorURL, name), inDatabase(t, appURL, name), inDatabase(t, readerURL, name)

	if err := migrateTo(ctx, mURL, 2, quiet); err != nil {
		t.Fatal(err)
	}
	app, err := pgxpool.New(ctx, aURL)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	var container int32
	err = app.QueryRow(ctx, `INSERT INTO blackbox.containers (docker_id, project, service, name, image, version, first_seen, last_seen, checkpoint_ns)
		VALUES ('c', 'p', 's', 'n', 'i', 'v', $1, $1, 0) RETURNING id`, day).Scan(&container)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if _, err := app.Exec(ctx, `INSERT INTO blackbox.records (container_id, ts, stream, level, format, message) VALUES ($1, $2, 1, 20, 0, 'before')`,
			container, day.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	// History that's already gone, out of id order, as retention leaves it.
	if _, err := app.Exec(ctx, `DELETE FROM blackbox.records WHERE id = (SELECT MAX(id) FROM blackbox.records)`); err != nil {
		t.Fatal(err)
	}

	// v0.0.2's collector, mid-save when the new version's migration starts.
	legacy, err := app.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Rollback(ctx)
	if _, err := legacy.Exec(ctx, `INSERT INTO blackbox.records (container_id, ts, stream, level, format, message) VALUES ($1, $2, 1, 20, 0, 'in flight')`, container, day); err != nil {
		t.Fatal(err)
	}
	migrated := make(chan error, 1)
	go func() { migrated <- migrateTo(ctx, mURL, 0, quiet) }()

	// The migration waits for the save, so no id is handed out unseen by the feed's start.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		app.QueryRow(ctx, `SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
			WHERE c.relname = 'records' AND NOT l.granted`).Scan(&waiting)
		if waiting > 0 {
			break
		}
		select {
		case err := <-migrated:
			t.Fatalf("the migration didn't wait for the save in flight: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the migration never waited for the save")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := legacy.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-migrated; err != nil {
		t.Fatal(err)
	}

	var seq int64
	if err := app.QueryRow(ctx, `SELECT MAX(id) FROM blackbox.records`).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	r, err := Connect(ctx, rURL, "reader")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rows, page := readAll(t, r, FeedRequest{}, 2)
	if len(rows) != 5 || rows[4].Message != "in flight" {
		t.Fatalf("the feed's first read = %q", messages(rows))
	}
	if page.State.Committed != seq || page.State.Evicted != seq {
		t.Errorf("state = %+v, want both highwaters at %d: nothing before the feed is certified", page.State, seq)
	}
	first, err := r.Feed(ctx, FeedRequest{Limit: 1}, func(Row) bool { return true })
	if err != nil || first.State.Evicted <= 0 {
		t.Errorf("the start must say a gap is possible: %+v, %v", first.State, err)
	}

	// The new collector's saves, after the feed's start, are complete; so are v0.0.2's, on rollback.
	s, err := Connect(ctx, aURL, "app")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Save(ctx, Batch{Records: []Record{{ContainerID: container, Time: day, Message: "new"}}}, day); err != nil {
		t.Fatal(err)
	}
	if _, err := app.Exec(ctx, `INSERT INTO blackbox.records (container_id, ts, stream, level, format, message) VALUES ($1, $2, 1, 20, 0, 'old again')`, container, day); err != nil {
		t.Fatal(err)
	}
	rows, after := readAll(t, r, next(page), 10)
	if messages(rows) != "new,old again" || after.State.Evicted > page.Last {
		t.Errorf("after = %q, %+v", messages(rows), after.State)
	}
	if v, _, err := r.SchemaVersion(ctx); err != nil || v != 3 {
		t.Errorf("schema version %d, %v", v, err)
	}
}

// TestTheFeedMigrationNeedsPgControlSystem revokes what the feed needs, then grants it back as the error says.
func TestTheFeedMigrationNeedsPgControlSystem(t *testing.T) {
	const name = "blackbox_permission_test"
	scratchDatabase(t, name)
	ctx := context.Background()
	mURL := inDatabase(t, migratorURL, name)
	admin, err := pgx.Connect(ctx, inDatabase(t, adminURL, name))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, `REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC`); err != nil {
		t.Fatal(err)
	}

	err = migrateTo(ctx, mURL, 0, quiet)
	if err == nil || !strings.Contains(err.Error(), "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO blackbox_owner, blackbox_app, blackbox_reader") {
		t.Fatalf("the migration must stop and say what to grant: %v", err)
	}
	var tables int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM pg_tables WHERE schemaname = 'blackbox' AND tablename = 'feed_state'`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("the failed migration changed the schema: %d, %v", tables, err)
	}

	// The fix the error names, and nothing broader.
	if _, err := admin.Exec(ctx, `GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO blackbox_owner, blackbox_app, blackbox_reader`); err != nil {
		t.Fatal(err)
	}
	if err := migrateTo(ctx, mURL, 0, quiet); err != nil {
		t.Fatal(err)
	}
	s, r := stores(t, name)
	defer s.Close()
	defer r.Close()
	tr := add(t, s, "lys", "lys", "lys", "v1")
	write(t, s, tr, day, 20, "after the grant")
	if rows, _ := readAll(t, r, FeedRequest{}, 10); messages(rows) != "after the grant" {
		t.Errorf("read %q", messages(rows))
	}
}
