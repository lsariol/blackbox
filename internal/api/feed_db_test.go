package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/lsariol/blackbox/internal/containers"
	"github.com/lsariol/blackbox/internal/store"
)

// scratchURLs makes an empty database for this package's tests, so they can't meet the store's; dropped at the end.
func scratchURLs(t *testing.T, name string) (migrator, app, reader string) {
	t.Helper()
	admin := os.Getenv("BLACKBOX_TEST_DATABASE_ADMIN_URL")
	urls := []string{os.Getenv("BLACKBOX_TEST_DATABASE_MIGRATOR_URL"), os.Getenv("BLACKBOX_TEST_DATABASE_URL"), os.Getenv("BLACKBOX_TEST_DATABASE_READER_URL")}
	if admin == "" || urls[0] == "" || urls[1] == "" || urls[2] == "" {
		t.Skip("no test database: run scripts/test-db.sh up, then eval \"$(scripts/test-db.sh env)\"")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
		conn.Close(context.Background())
	})
	for _, sql := range []string{
		"DROP DATABASE IF EXISTS " + name + " WITH (FORCE)",
		"CREATE DATABASE " + name + " OWNER blackbox_owner",
		"REVOKE ALL ON DATABASE " + name + " FROM PUBLIC",
		"GRANT CONNECT ON DATABASE " + name + " TO blackbox_migrator, blackbox_app, blackbox_reader",
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	for i, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + name
		urls[i] = u.String()
	}
	return urls[0], urls[1], urls[2]
}

// TestFeedAgainstPostgres reads the feed through the handler from a real database (scripts/test-db.sh).
func TestFeedAgainstPostgres(t *testing.T) {
	migratorURL, appURL, readerURL := scratchURLs(t, "blackbox_api_test")
	ctx := context.Background()
	if err := store.Migrate(ctx, migratorURL, slogDiscard()); err != nil {
		t.Fatal(err)
	}
	app, err := store.Connect(ctx, appURL, "app")
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	db, err := store.Connect(ctx, readerURL, "reader")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := newFeedServer(t, nil, withTide())
	s.db, s.dbErr = db, nil

	// A fresh database: the first read is empty and certifies everything after it.
	page := func(path string) FeedAnswer {
		t.Helper()
		code, body, _ := call(t, s, path, tideToken)
		if code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, code, body)
		}
		return decode[FeedAnswer](t, body)
	}
	p := page("/v1/log-feed")
	for p.HasMore {
		p = page("/v1/log-feed?cursor=" + p.NextCursor)
	}
	cursor := p.NextCursor

	day := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	tr, err := app.Register(ctx, containers.Container{ID: strings.Repeat("f", 64), Name: "feed-e2e", Project: "web", Service: "site", Image: "img", Version: "v1", CreatedAt: day}, day.UnixNano(), day)
	if err != nil {
		t.Fatal(err)
	}
	b := store.Batch{Records: []store.Record{
		{ContainerID: tr.ID, Time: day, Stream: 1, Level: 20, Format: 1, Message: "hello", Attrs: []byte(`{"ip":"198.51.100.7","status":204}`)},
		{ContainerID: tr.ID, Time: day.Add(-time.Hour), Stream: 2, Level: 40, Message: "earlier, saved later", AttrsDropped: true},
	}}
	if err := app.Save(ctx, b, day); err != nil {
		t.Fatal(err)
	}

	p = page("/v1/log-feed?limit=1&cursor=" + cursor)
	if len(p.Records) != 1 || !p.HasMore || p.Coverage.RetentionGapPossible || p.Coverage.State != CoverageComplete || p.Coverage.OldestAvailable == nil {
		t.Fatalf("page = %+v", p)
	}
	var first FeedRecord
	json.Unmarshal(p.Records[0], &first)
	if first.Message != "hello" || *first.Project != "web" || !strings.Contains(string(first.Attrs), `"ip":"198.51.100.7"`) {
		t.Errorf("first = %+v %s", first, first.Attrs)
	}
	p = page("/v1/log-feed?cursor=" + p.NextCursor)
	var second FeedRecord
	json.Unmarshal(p.Records[0], &second)
	if len(p.Records) != 1 || p.HasMore || second.Message != "earlier, saved later" || !second.AttrsDropped || second.ID <= first.ID {
		t.Errorf("second = %+v", p)
	}
	empty := page("/v1/log-feed?cursor=" + p.NextCursor)
	if len(empty.Records) != 0 || empty.NextCursor != p.NextCursor {
		t.Errorf("empty = %+v", empty)
	}

	code, body, _ := call(t, s, "/v1/status", tideToken)
	st := decode[StatusAnswer](t, body)
	if code != http.StatusOK || st.Feed == nil || st.Feed.Epoch != p.Coverage.Epoch {
		t.Errorf("status = %d %s", code, body)
	}
}

func slogDiscard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
