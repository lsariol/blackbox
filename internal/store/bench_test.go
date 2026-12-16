package store

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lsariol/blackbox/internal/containers"
)

// benchBatch is one flush's worth of lines for tr, starting at at, a millisecond apart.
func benchBatch(tr Tracked, at time.Time, n int) Batch {
	b := Batch{Checkpoints: map[int32]int64{}}
	msg := strings.Repeat("request handled ", 12)
	for i := range n {
		ts := at.Add(time.Duration(i) * time.Millisecond)
		r := Record{ContainerID: tr.ID, Time: ts, Stream: 1, Level: 20, Format: 1, Message: fmt.Sprintf("%s%d", msg, i)}
		if i%2 == 0 {
			r.Attrs = []byte(fmt.Sprintf(`{"ip":"192.0.2.%d","status":200,"dur_ms":%d,"path":"/v1/x"}`, i%250, i))
		}
		b.Records = append(b.Records, r)
		b.Checkpoints[tr.ID] = ts.UnixNano()
	}
	return b
}

// fill saves total lines in batches of 1000 over the hour after at.
func fill(b *testing.B, s *Store, tr Tracked, at time.Time, total int) {
	b.Helper()
	for done := 0; done < total; done += 1000 {
		if err := s.Save(context.Background(), benchBatch(tr, at.Add(time.Duration(done)*time.Millisecond), 1000), at); err != nil {
			b.Fatal(err)
		}
	}
	// Only the owner may analyze, so plans don't depend on when autovacuum last ran.
	m, err := Connect(context.Background(), migratorURL, "BLACKBOX_TEST_DATABASE_MIGRATOR_URL")
	if err != nil {
		b.Fatal(err)
	}
	defer m.Close()
	if _, err := m.pool.Exec(context.Background(), "VACUUM ANALYZE blackbox.records"); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkSave1000(b *testing.B) {
	s := openBench(b)
	tr := addBench(b, s, "lys")
	ctx := context.Background()
	b.ResetTimer()
	for i := range b.N {
		if err := s.Save(ctx, benchBatch(tr, day.Add(time.Duration(i)*time.Second), 1000), day); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*1000)/b.Elapsed().Seconds(), "lines/s")
}

// BenchmarkSaveRefused is the slower path a batch takes when Postgres refuses two lines' fields and a third line.
func BenchmarkSaveRefused(b *testing.B) {
	s := openBench(b)
	tr := addBench(b, s, "lys")
	ctx := context.Background()
	b.ResetTimer()
	for i := range b.N {
		batch := benchBatch(tr, day.Add(time.Duration(i)*time.Second), 1000)
		batch.Records[200].Attrs, batch.Records[700].Attrs = []byte(refusedFields), []byte(refusedFields)
		batch.Records[501].Message = "a\x00b"
		if err := s.Save(ctx, batch, day); !IsBadData(err) {
			b.Fatal(err)
		}
		if rep, err := s.SaveIsolated(ctx, batch, day); err != nil || rep != (SaveReport{FieldsDropped: 2, Refused: 1}) {
			b.Fatal(rep, err)
		}
	}
}

// BenchmarkSaveContended has four writers at once, as two overlapping collectors would be.
func BenchmarkSaveContended(b *testing.B) {
	s := openBench(b)
	tr := addBench(b, s, "lys")
	ctx := context.Background()
	var n atomic.Int64
	b.SetParallelism(1)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := n.Add(1)
			if err := s.Save(ctx, benchBatch(tr, day.Add(time.Duration(i)*time.Second), 250), day); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkSearch(b *testing.B) {
	s := openBench(b)
	tr := addBench(b, s, "lys")
	fill(b, s, tr, day, 200_000)
	ctx := context.Background()
	queries := map[string]Query{
		"newest":     {From: day.Add(-time.Hour), To: day.Add(2 * time.Hour), Limit: 100},
		"text":       {From: day.Add(-time.Hour), To: day.Add(2 * time.Hour), Limit: 100, Text: "handled 199"},
		"field":      {From: day.Add(-time.Hour), To: day.Add(2 * time.Hour), Limit: 100, Fields: []Field{{"ip", "192.0.2.7"}}},
		"oldest1000": {From: day.Add(-time.Hour), To: day.Add(2 * time.Hour), Limit: 1000, Oldest: true},
	}
	for name, q := range queries {
		b.Run(name, func(b *testing.B) {
			for range b.N {
				if _, err := s.Search(ctx, q); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkRetain100k deletes 100,000 lines past retention per run.
func BenchmarkRetain100k(b *testing.B) {
	s := openBench(b)
	tr := addBench(b, s, "lys")
	ctx := context.Background()
	for range b.N {
		b.StopTimer()
		fill(b, s, tr, day, 100_000)
		b.StartTimer()
		deleted, _, err := s.Retain(ctx, day.Add(Retention+2*time.Hour))
		if err != nil {
			b.Fatal(err)
		}
		if deleted != 100_000 {
			b.Fatalf("deleted %d", deleted)
		}
	}
}

func openBench(b *testing.B) *Store {
	b.Helper()
	if migratorURL == "" || appURL == "" || readerURL == "" {
		b.Skip("no test database: run scripts/test-db.sh up, then eval \"$(scripts/test-db.sh env)\"")
	}
	ctx := context.Background()
	var migrateErr error
	migrateOnce.Do(func() { migrateErr = Migrate(ctx, migratorURL, quiet) })
	if migrateErr != nil {
		b.Fatal(migrateErr)
	}
	s, err := Connect(ctx, appURL, "BLACKBOX_TEST_DATABASE_URL")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(s.Close)
	for _, table := range []string{"gaps", "records", "containers", "collector_status"} {
		if _, err := s.pool.Exec(ctx, "DELETE FROM blackbox."+table); err != nil {
			b.Fatal(err)
		}
	}
	return s
}

func addBench(b *testing.B, s *Store, name string) Tracked {
	b.Helper()
	c := containers.Container{ID: strings.Repeat(name[:1], 64), Name: name, Project: name, Service: name, Image: "img", Version: "v1", CreatedAt: day}
	tr, err := s.Register(context.Background(), c, day.UnixNano(), day)
	if err != nil {
		b.Fatal(err)
	}
	return tr
}

// BenchmarkFeedPage reads 1,000 records a page from 200,000, as a consumer catching up does.
func BenchmarkFeedPage(b *testing.B) {
	s := openBench(b)
	tr := addBench(b, s, "lys")
	fill(b, s, tr, day, 200_000)
	r, err := Connect(context.Background(), readerURL, "BLACKBOX_TEST_DATABASE_READER_URL")
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	ctx := context.Background()
	var low int64
	s.pool.QueryRow(ctx, "SELECT MIN(id) - 1 FROM blackbox.records").Scan(&low)
	req := FeedRequest{After: low, Limit: 1000}
	b.ResetTimer()
	for range b.N {
		n := 0
		page, err := r.Feed(ctx, req, func(Row) bool { n++; return true })
		if err != nil {
			b.Fatal(err)
		}
		if n != 1000 {
			b.Fatalf("page of %d", n)
		}
		req = FeedRequest{Epoch: page.State.Epoch, After: page.Last, Limit: 1000}
		if !page.More {
			req.After = low
		}
	}
}
