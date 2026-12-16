package collector

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/lsariol/blackbox/internal/store"
)

// refusingStore refuses a batch whose fields hold "refuse" or with a "poison" line, as Postgres refuses a value it can't store.
type refusingStore struct {
	*fakeStore
	downOnce *bool
}

func (s refusingStore) Save(ctx context.Context, b store.Batch, now time.Time) error {
	for _, r := range b.Records {
		if refused(r) || poison(r) {
			return &pgconn.PgError{Code: "22P05", Message: "unsupported Unicode escape sequence"}
		}
	}
	return s.fakeStore.Save(ctx, b, now)
}

// SaveIsolated leaves out what the store would: refused fields, and poison lines as gaps; downOnce fails its first call.
func (s refusingStore) SaveIsolated(ctx context.Context, b store.Batch, now time.Time) (store.SaveReport, error) {
	s.mu.Lock()
	down := *s.downOnce
	*s.downOnce = false
	s.mu.Unlock()
	if down {
		return store.SaveReport{}, errors.New("database: connection lost")
	}
	var rep store.SaveReport
	var gaps []store.Gap
	kept := make([]store.Record, 0, len(b.Records))
	for _, r := range b.Records {
		switch {
		case poison(r):
			rep.Refused++
			gaps = append(gaps, store.Gap{Kind: store.GapRecordRefused, ContainerID: &r.ContainerID, From: r.Time, To: r.Time, NotedAt: now})
			continue
		case refused(r):
			r.Attrs, r.AttrsDropped = nil, true
			rep.FieldsDropped++
		}
		kept = append(kept, r)
	}
	b.Records = kept
	if err := s.fakeStore.Save(ctx, b, now); err != nil {
		return store.SaveReport{}, err
	}
	s.mu.Lock()
	s.gaps = append(s.gaps, gaps...)
	s.mu.Unlock()
	return rep, nil
}

func refused(r store.Record) bool { return strings.Contains(string(r.Attrs), `"refuse"`) }

func poison(r store.Record) bool { return strings.Contains(r.Message, "poison") }

func TestOnlyTheRefusedLineLosesItsFields(t *testing.T) {
	s := runRefusing(t, false, time.Hour)
	checkOnlyRefusedDropped(t, s)
}

func TestALostConnectionWhileIsolatingSavesNothingTwice(t *testing.T) {
	s := runRefusing(t, true, 50*time.Millisecond)
	checkOnlyRefusedDropped(t, s)
}

// runRefusing reads three lines, one with fields Postgres refuses, and stops.
func runRefusing(t *testing.T, downOnce bool, flush time.Duration) *fakeStore {
	d, s := newFakeDocker(), newFakeStore()
	d.add(running("web"))
	d.write("web", t0.Add(time.Second), `{"level":"INFO","msg":"bad","name":"refuse"}`)
	d.write("web", t0.Add(2*time.Second), `{"level":"INFO","msg":"good","ip":"192.0.2.1","status":200}`)
	d.write("web", t0.Add(3*time.Second), "plain")

	c := New(Options{
		Version:   "test",
		Docker:    d,
		OpenStore: func(context.Context) (Store, error) { return refusingStore{s, &downOnce}, nil },
		Heartbeat: filepath.Join(t.TempDir(), "heartbeat"),
		Log:       quiet,
	})
	c.timing = timing{
		flush: flush, scan: 10 * time.Millisecond, report: time.Hour, stuck: time.Hour,
		quiet: time.Hour, retry: 20 * time.Millisecond, firstRetain: time.Hour, retain: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	// With an hour's flush the lines wait for the one at shutdown, so all three are in one batch.
	time.Sleep(500 * time.Millisecond)
	cancel()
	<-done
	if downOnce {
		t.Fatal("the save never failed: the test didn't run the retry")
	}
	return s
}

func checkOnlyRefusedDropped(t *testing.T, s *fakeStore) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var got []string
	for _, r := range s.records {
		got = append(got, r.Message)
		switch r.Message {
		case "bad":
			if r.Attrs != nil || !r.AttrsDropped {
				t.Errorf("the refused line: attrs %s, dropped %v", r.Attrs, r.AttrsDropped)
			}
		case "good":
			if string(r.Attrs) == "" || r.AttrsDropped {
				t.Errorf("a line Postgres accepted lost its fields: attrs %s, dropped %v", r.Attrs, r.AttrsDropped)
			}
		default:
			if r.AttrsDropped {
				t.Errorf("%q had no fields to lose", r.Message)
			}
		}
	}
	if strings.Join(got, ",") != "bad,good,plain" {
		t.Errorf("saved %q, want each line once, in order", got)
	}
}
