package collector

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/lsariol/blackbox/internal/store"
)

// refusingStore refuses a batch whose fields hold "refuse", as Postgres refuses a value it can't store.
type refusingStore struct {
	*fakeStore
}

func (s refusingStore) Save(ctx context.Context, b store.Batch, now time.Time) error {
	for _, r := range b.Records {
		if strings.Contains(string(r.Attrs), `"refuse"`) {
			return &pgconn.PgError{Code: "22P05", Message: "unsupported Unicode escape sequence"}
		}
	}
	return s.fakeStore.Save(ctx, b, now)
}

func TestRefusedFieldsAreMarkedDropped(t *testing.T) {
	d, s := newFakeDocker(), newFakeStore()
	d.add(running("web"))
	d.write("web", t0.Add(time.Second), `{"level":"INFO","msg":"bad","name":"refuse"}`)
	d.write("web", t0.Add(2*time.Second), `{"level":"INFO","msg":"good","ip":"192.0.2.1","status":200}`)
	d.write("web", t0.Add(3*time.Second), "plain")

	c := New(Options{
		Version:   "test",
		Docker:    d,
		OpenStore: func(context.Context) (Store, error) { return refusingStore{s}, nil },
		Heartbeat: filepath.Join(t.TempDir(), "heartbeat"),
		Log:       quiet,
	})
	c.timing = timing{
		flush: time.Hour, scan: 10 * time.Millisecond, report: time.Hour, stuck: time.Hour,
		quiet: time.Hour, retry: 20 * time.Millisecond, firstRetain: time.Hour, retain: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	// The lines wait for the flush at shutdown, so all three are in one batch.
	time.Sleep(500 * time.Millisecond)
	cancel()
	<-done

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.records) != 3 {
		t.Fatalf("records = %+v", s.records)
	}
	for _, r := range s.records {
		hadFields := r.Message != "plain"
		if r.Attrs != nil || r.AttrsDropped != hadFields {
			t.Errorf("%q: attrs %s, dropped %v; want no attrs, dropped %v", r.Message, r.Attrs, r.AttrsDropped, hadFields)
		}
	}
}
