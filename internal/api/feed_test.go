package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lsariol/blackbox/internal/store"
)

var update = flag.Bool("update", false, "rewrite the feed's fixtures in testdata/feed from what the API answers")

const (
	tideToken = "a1b2c3d4e5f60718293a4b5c6d7e8f90"
	epoch     = "3f0c9a52-7d1e-4b8a-9c2f-5e6d7a8b9c0d"
	oldEpoch  = "0b7e2f1c-1111-4c3a-8d2e-9f0a1b2c3d4e"
)

// Feed answers for the search's fake from a fakeFeed, or says there's none.
func (f *fakeReader) Feed(ctx context.Context, req store.FeedRequest, take func(store.Row) bool) (store.FeedPage, error) {
	return store.FeedPage{}, errors.New("no feed in this fake")
}

// fakeFeed is a database's feed: rows in id order, up to Committed, as store.Feed reads them.
type fakeFeed struct {
	*fakeReader
	state store.FeedState
	rows  []store.Row
	last  store.FeedRequest
}

func (f *fakeFeed) Feed(ctx context.Context, req store.FeedRequest, take func(store.Row) bool) (store.FeedPage, error) {
	f.last = req
	if f.err != nil {
		return store.FeedPage{}, f.err
	}
	switch {
	case f.state.Restored:
		return store.FeedPage{}, &store.FeedConflict{Code: store.ConflictRestored, State: f.state}
	case req.Epoch != "" && req.Epoch != f.state.Epoch:
		return store.FeedPage{}, &store.FeedConflict{Code: store.ConflictEpoch, State: f.state}
	case req.After > f.state.Committed:
		return store.FeedPage{}, &store.FeedConflict{Code: store.ConflictAhead, State: f.state}
	}
	page := store.FeedPage{State: f.state, Last: req.After}
	taken := 0
	for _, r := range f.rows {
		if r.ID <= req.After || r.ID > f.state.Committed {
			continue
		}
		if taken == req.Limit || !take(r) {
			page.More = true
			return page, nil
		}
		page.Last, taken = r.ID, taken+1
	}
	page.Last = f.state.Committed
	return page, nil
}

// feedRows are synthetic: documentation addresses, made-up names.
func feedRows() []store.Row {
	t := time.Date(2026, 12, 1, 9, 30, 0, 123456000, time.UTC)
	return []store.Row{
		{ID: 41, Time: t, Project: "web", Service: "site", Container: "web-site", Image: "example/site:1.4.0", Version: "v1.4.0",
			Stream: 1, Level: 20, Format: 1, Message: "request handled",
			Attrs: []byte(`{"ip": "192.0.2.10", "path": "/docs", "status": 200, "dur_ms": 12.5, "request_id": "req-0001"}`)},
		{ID: 43, Time: t.Add(-48 * time.Hour), Project: "", Service: "proxy", Container: "proxy", Image: "example/proxy:2",
			Stream: 2, Level: 0, Message: "upstream reset by peer", Truncated: true},
		{ID: 44, Time: t.Add(time.Second), Project: "web", Service: "site", Container: "web-site", Image: "example/site:1.4.0", Version: "v1.4.0",
			Stream: 2, Level: 40, Format: 2, Message: "saving failed token=[redacted]", Redacted: true, AttrsDropped: true},
	}
}

func feedState() store.FeedState {
	oldest := time.Date(2026, 11, 16, 0, 0, 1, 0, time.UTC)
	return store.FeedState{Epoch: epoch, EpochStartedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		Committed: 45, Evicted: 12, Oldest: &oldest}
}

func newFeedServer(t *testing.T, f *fakeFeed, env map[string]string) *Server {
	t.Helper()
	s, err := New(Options{
		Version: "v0.0.0",
		Getenv:  func(key string) string { return env[key] },
		Log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if f != nil {
		s.db, s.dbErr = f, nil
	}
	return s
}

func withTide() map[string]string {
	env := map[string]string{"SHARED_BLACKBOX_TIDE_TOKEN": tideToken}
	for k, v := range tokens {
		env[k] = v
	}
	return env
}

func cursorAt(e string, pos int64) string {
	return encodeFeedCursor(feedCursor{Epoch: e, Position: pos})
}

// fixture compares an answer with testdata/feed/v1/<name>.json, as JSON values.
func fixture(t *testing.T, name string, status int, body string) {
	t.Helper()
	path := filepath.Join("testdata", "feed", FeedVersion, name+".json")
	got := map[string]any{"status": status, "body": json.RawMessage(body)}
	if *update {
		out, err := json.MarshalIndent(got, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test ./internal/api -run Fixtures -update to write it)", err)
	}
	var a, b any
	gotJSON, _ := json.Marshal(got)
	if err := json.Unmarshal(gotJSON, &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want, &b); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Errorf("%s differs from the answer:\n%s", path, gotJSON)
	}
}

func TestFeedFixtures(t *testing.T) {
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: feedState(), rows: feedRows()}, withTide())
	cases := []struct{ name, path string }{
		{"first-page", "/v1/log-feed?limit=2"},
		{"next-page", "/v1/log-feed?cursor=" + cursorAt(epoch, 43)},
		{"empty-poll", "/v1/log-feed?cursor=" + cursorAt(epoch, 45)},
		{"error-epoch-mismatch", "/v1/log-feed?cursor=" + cursorAt(oldEpoch, 45)},
		{"error-cursor-ahead", "/v1/log-feed?cursor=" + cursorAt(epoch, 46)},
		{"error-invalid-cursor", "/v1/log-feed?cursor=bm90LWEtY3Vyc29y"},
		{"error-invalid-limit", "/v1/log-feed?limit=1001"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			code, body, h := call(t, s, c.path, tideToken)
			if ct := h.Get("Content-Type"); ct != "application/json" {
				t.Errorf("content type %q", ct)
			}
			fixture(t, c.name, code, body)
		})
	}
}

func TestFeedPages(t *testing.T) {
	f := &fakeFeed{fakeReader: &fakeReader{}, state: feedState(), rows: feedRows()}
	s := newFeedServer(t, f, withTide())

	code, body, _ := call(t, s, "/v1/log-feed?limit=2", tideToken)
	first := decode[FeedAnswer](t, body)
	if code != http.StatusOK || len(first.Records) != 2 || !first.HasMore {
		t.Fatalf("%d: %s", code, body)
	}
	if f.last.Epoch != "" || f.last.After != 0 || f.last.Limit != 2 {
		t.Errorf("request = %+v", f.last)
	}
	if !first.Coverage.RetentionGapPossible || first.Coverage.State != CoverageGap || first.Coverage.Epoch != epoch {
		t.Errorf("a reader starting before the evicted highwater may have missed records: %+v", first.Coverage)
	}
	if c, err := decodeFeedCursor(first.NextCursor); err != nil || c.Position != 43 || c.Epoch != epoch {
		t.Errorf("cursor = %+v, %v", c, err)
	}

	_, body, _ = call(t, s, "/v1/log-feed?cursor="+first.NextCursor, tideToken)
	second := decode[FeedAnswer](t, body)
	if len(second.Records) != 1 || second.HasMore || second.Coverage.RetentionGapPossible {
		t.Fatalf("second = %s", body)
	}
	var rec FeedRecord
	if err := json.Unmarshal(second.Records[0], &rec); err != nil || rec.ID != 44 || !rec.AttrsDropped || rec.Level != "error" {
		t.Errorf("record = %+v, %v", rec, err)
	}
	// The last page passes the rolled-back id 45 too: the highwater, not the last record.
	if c, _ := decodeFeedCursor(second.NextCursor); c.Position != 45 {
		t.Errorf("cursor = %+v", c)
	}

	_, body, _ = call(t, s, "/v1/log-feed?cursor="+second.NextCursor, tideToken)
	empty := decode[FeedAnswer](t, body)
	if len(empty.Records) != 0 || empty.HasMore || empty.NextCursor != second.NextCursor || !strings.Contains(body, `"records":[]`) {
		t.Errorf("an empty poll keeps its cursor and says records: []: %s", body)
	}
}

func TestFeedRecordKeepsTheSearchShape(t *testing.T) {
	rows := feedRows()
	b, err := json.Marshal(FeedRecord{Record: toRecord(rows[0])})
	if err != nil {
		t.Fatal(err)
	}
	var feedKeys, searchKeys map[string]json.RawMessage
	json.Unmarshal(b, &feedKeys)
	b2, _ := json.Marshal(toRecord(rows[0]))
	json.Unmarshal(b2, &searchKeys)
	for k := range searchKeys {
		if _, ok := feedKeys[k]; !ok {
			t.Errorf("the feed lacks %q", k)
		}
	}
	if len(feedKeys) != len(searchKeys)+1 || feedKeys["attrs_dropped"] == nil {
		t.Errorf("the feed adds only attrs_dropped: %s", b)
	}
	if !bytes.Contains(b, []byte(`"ip":"192.0.2.10"`)) || !bytes.Contains(b, []byte(`"status":200`)) || !bytes.Contains(b, []byte(`"dur_ms":12.5`)) {
		t.Errorf("fields must come as stored, typed: %s", b)
	}
}

func TestFeedCapsBytes(t *testing.T) {
	big := strings.Repeat("x", 300<<10)
	var rows []store.Row
	for i := range 40 {
		rows = append(rows, store.Row{ID: int64(i + 1), Time: now, Service: "s", Container: "c", Image: "i", Message: big})
	}
	st := feedState()
	st.Committed, st.Evicted = 40, 0
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: st, rows: rows}, withTide())

	_, body, _ := call(t, s, "/v1/log-feed", tideToken)
	page := decode[FeedAnswer](t, body)
	size := len(page.Records) - 1
	for _, r := range page.Records {
		size += len(r)
	}
	if len(page.Records) == 0 || len(page.Records) >= 40 || !page.HasMore || size > maxFeedBytes {
		t.Fatalf("%d records, %d bytes, more %v", len(page.Records), size, page.HasMore)
	}
	if c, _ := decodeFeedCursor(page.NextCursor); c.Position != int64(len(page.Records)) {
		t.Errorf("the cursor must stop at the last record sent: %+v", c)
	}

	// A record over the cap alone still comes, so the reader can't get stuck.
	rows = []store.Row{{ID: 1, Time: now, Service: "s", Container: "c", Image: "i", Message: strings.Repeat("y", maxFeedBytes+1)}}
	st.Committed = 1
	s = newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: st, rows: rows}, withTide())
	_, body, _ = call(t, s, "/v1/log-feed", tideToken)
	if page := decode[FeedAnswer](t, body); len(page.Records) != 1 || page.HasMore {
		t.Errorf("records %d, more %v", len(page.Records), page.HasMore)
	}
}

func TestFeedRefusesBadRequests(t *testing.T) {
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: feedState()}, withTide())
	cases := map[string]string{
		"/v1/log-feed?limit=0":                                     "invalid_request",
		"/v1/log-feed?limit=abc":                                   "invalid_request",
		"/v1/log-feed?from=2026-12-01T00:00:00Z":                   "invalid_request",
		"/v1/log-feed?limit=1&limit=2":                             "invalid_request",
		"/v1/log-feed?cursor=":                                     "invalid_cursor",
		"/v1/log-feed?cursor=" + strings.Repeat("A", 201):          "invalid_cursor",
		"/v1/log-feed?cursor=" + cursorAt("NOT-A-UUID", 1):         "invalid_cursor",
		"/v1/log-feed?cursor=" + encodeCursor(store.Cursor{ID: 5}): "invalid_cursor",
		"/v1/log-feed?cursor=" + b64("f1:"+epoch+":-1"):            "invalid_cursor",
		"/v1/log-feed?cursor=" + b64("f1:"+epoch+":007"):           "invalid_cursor",
		"/v1/log-feed?cursor=" + b64("f2:"+epoch+":7"):             "invalid_cursor",
	}
	for path, want := range cases {
		code, body, _ := call(t, s, path, tideToken)
		if code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", path, code, body)
			continue
		}
		if e := decode[FeedError](t, body); e.Code != want || e.Error == "" {
			t.Errorf("%s: %s, want code %q", path, body, want)
		}
	}
}

func b64(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func TestFeedConflicts(t *testing.T) {
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: feedState()}, withTide())
	for path, want := range map[string]string{
		"/v1/log-feed?cursor=" + cursorAt(oldEpoch, 3): store.ConflictEpoch,
		"/v1/log-feed?cursor=" + cursorAt(epoch, 900):  store.ConflictAhead,
	} {
		code, body, _ := call(t, s, path, tideToken)
		e := decode[FeedError](t, body)
		if code != http.StatusConflict || e.Code != want || e.Epoch == nil || *e.Epoch != epoch || e.Error == "" {
			t.Errorf("%s: %d %s", path, code, body)
		}
	}
}

// TestFeedRestorePending is a restored database before its new epoch: every read waits, with or without a cursor.
func TestFeedRestorePending(t *testing.T) {
	st := feedState()
	st.Restored = true
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: st, rows: feedRows()}, withTide())
	for _, path := range []string{"/v1/log-feed", "/v1/log-feed?cursor=" + cursorAt(epoch, 45)} {
		code, body, h := call(t, s, path, tideToken)
		e := decode[FeedError](t, body)
		if code != http.StatusServiceUnavailable || e.Code != store.ConflictRestored || e.Epoch != nil || h.Get("Retry-After") != restoreRetry {
			t.Errorf("%s: %d %s %v", path, code, body, h)
		}
		fixture(t, "error-restore-pending", code, body)
	}
}

func TestFeedDatabaseProblems(t *testing.T) {
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{err: errors.New("database: down")}, state: feedState()}, withTide())
	if code, _, _ := call(t, s, "/v1/log-feed", tideToken); code != http.StatusServiceUnavailable {
		t.Errorf("down: %d", code)
	}
	s = newFeedServer(t, nil, withTide())
	if code, _, _ := call(t, s, "/v1/log-feed", tideToken); code != http.StatusServiceUnavailable {
		t.Errorf("not connected: %d", code)
	}
}

func TestScopes(t *testing.T) {
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: feedState(), rows: feedRows()}, withTide())
	cases := []struct {
		path string
		want map[string]int // token → status
	}{
		{"/v1/log-feed", map[string]int{token: 403, vistaToken: 403, tideToken: 200}},
		{"/v1/status", map[string]int{token: 200, vistaToken: 200, tideToken: 200}},
		{"/v1/gaps", map[string]int{token: 200, vistaToken: 200, tideToken: 200}},
		{"/v1/logs", map[string]int{token: 200, vistaToken: 200, tideToken: 403}},
		{"/v1/logs/1", map[string]int{tideToken: 403}},
		{"/v1/logs/1/context", map[string]int{tideToken: 403}},
		{"/v1/sources", map[string]int{tideToken: 403}},
		{"/v1/migrations", map[string]int{tideToken: 403}},
		{"/v1/stats/errors", map[string]int{tideToken: 403}},
		{"/v1/stats/errors/groups", map[string]int{tideToken: 403}},
	}
	for _, c := range cases {
		for tok, want := range c.want {
			if code, body, _ := call(t, s, c.path, tok); code != want {
				t.Errorf("%s with %s…: %d, want %d: %s", c.path, tok[:4], code, want, body)
			}
		}
	}
	_, body, _ := call(t, s, "/v1/logs", tideToken)
	if !strings.Contains(body, "logs:read") {
		t.Errorf("403 should name the scope: %s", body)
	}
	_, body, _ = call(t, s, "/v1/log-feed", token)
	if !strings.Contains(body, "feed:read") {
		t.Errorf("403 should name the scope: %s", body)
	}
}

func TestTideTokenIsOptional(t *testing.T) {
	// Without it the API starts as before, and the token is simply unknown.
	s := newFeedServer(t, &fakeFeed{fakeReader: &fakeReader{}, state: feedState()}, tokens)
	if code, _, _ := call(t, s, "/v1/log-feed", tideToken); code != http.StatusUnauthorized {
		t.Errorf("unset tide token: %d", code)
	}
	if code, _, _ := call(t, s, "/v1/logs", token); code != http.StatusOK {
		t.Errorf("the CLI must keep working: %d", code)
	}
	for _, c := range Consumers(func(k string) string { return tokens[k] }) {
		if c.Name == "tide" && (c.Token != "off" || !c.Optional) {
			t.Errorf("tide = %+v", c)
		}
	}

	bad := map[string]string{
		"short":          "short",
		"blank":          "   ",
		"vista's":        vistaToken,
		"the CLI's":      token,
		"just too short": strings.Repeat("z", minTokenLength-1),
	}
	for name, value := range bad {
		env := withTide()
		env["SHARED_BLACKBOX_TIDE_TOKEN"] = value
		_, err := New(Options{Getenv: func(k string) string { return env[k] }})
		if strings.TrimSpace(value) == "" {
			if err != nil {
				t.Errorf("%s: a blank token is unset: %v", name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "SHARED_BLACKBOX_TIDE_TOKEN") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}
