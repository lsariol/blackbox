package collector

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lsariol/blackbox/internal/store"
)

// SaveIsolated is only reached after a refusal, which the plain fake never gives.
func (s *fakeStore) SaveIsolated(ctx context.Context, b store.Batch, now time.Time) (store.SaveReport, error) {
	return store.SaveReport{}, s.Save(ctx, b, now)
}

// logBuffer is a log the test can read while the collector writes it.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) count(text string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.buf.String(), text)
}

const refusedWarning = "Postgres refused lines even without their fields"

func TestAPoisonLineDoesNotStopCollection(t *testing.T) {
	d, s := newFakeDocker(), newFakeStore()
	d.add(running("web"))
	d.write("web", t0.Add(time.Second), "first")
	d.write("web", t0.Add(2*time.Second), `{"level":"ERROR","msg":"poison one","n":1}`)
	d.write("web", t0.Add(3*time.Second), "second")

	logs := &logBuffer{}
	down := false
	c := New(Options{
		Version:   "test",
		Docker:    d,
		OpenStore: func(context.Context) (Store, error) { return refusingStore{s, &down}, nil },
		Heartbeat: filepath.Join(t.TempDir(), "heartbeat"),
		Log:       slog.New(slog.NewTextHandler(logs, nil)),
	})
	c.timing = timing{
		flush: 20 * time.Millisecond, scan: 10 * time.Millisecond, report: time.Hour, stuck: time.Hour,
		quiet: time.Hour, retry: 20 * time.Millisecond, firstRetain: time.Hour, retain: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	eventually(t, "the lines around the first poison line", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.records) == 2
	})
	// Another poison line in a later batch, and a line after it.
	d.write("web", t0.Add(4*time.Second), "poison two")
	d.write("web", t0.Add(5*time.Second), "third")
	eventually(t, "the line after the second poison line", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.records) == 3
	})
	cancel()
	<-done

	s.mu.Lock()
	defer s.mu.Unlock()
	var got []string
	for _, r := range s.records {
		got = append(got, r.Message)
	}
	if strings.Join(got, ",") != "first,second,third" {
		t.Errorf("saved %q", got)
	}
	var refusedAt []time.Time
	for _, g := range s.gaps {
		if g.Kind == store.GapRecordRefused {
			refusedAt = append(refusedAt, g.From)
		}
	}
	if len(refusedAt) != 2 || !refusedAt[0].Equal(t0.Add(2*time.Second)) || !refusedAt[1].Equal(t0.Add(4*time.Second)) {
		t.Errorf("record_refused gaps at %v, want one for each poison line", refusedAt)
	}
	if n := logs.count(refusedWarning); n != 1 {
		t.Errorf("%d warnings within a minute, want 1:\n%s", n, logs.buf.String())
	}
	for _, r := range s.rows {
		if r.Checkpoint != t0.Add(5*time.Second).UnixNano() {
			t.Errorf("checkpoint %v: it must move past the poison lines with the batch", time.Unix(0, r.Checkpoint).UTC())
		}
	}
}

func TestRefusedLinesAreWarnedAboutOnceAMinute(t *testing.T) {
	logs := &logBuffer{}
	c := &Collector{opts: Options{Log: slog.New(slog.NewTextHandler(logs, nil))}}
	c.refusedUnwarned = 1
	c.warnRefused(t0)
	c.refusedUnwarned += 2
	c.warnRefused(t0.Add(30 * time.Second))
	if n := logs.count(refusedWarning); n != 1 || !strings.Contains(logs.buf.String(), "lines=1") {
		t.Fatalf("after 30 s: %s", logs.buf.String())
	}
	c.warnRefused(t0.Add(61 * time.Second))
	if n := logs.count(refusedWarning); n != 2 || !strings.Contains(logs.buf.String(), "lines=2") {
		t.Errorf("after a minute, the lines held back: %s", logs.buf.String())
	}
	c.warnRefused(t0.Add(200 * time.Second))
	if n := logs.count(refusedWarning); n != 2 {
		t.Errorf("a warning with nothing new: %s", logs.buf.String())
	}
}
