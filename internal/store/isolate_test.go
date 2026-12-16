package store

import (
	"context"
	"fmt"
	"testing"
	"time"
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
	dropped, err := s.SaveWithoutBadFields(ctx, b, day)
	if err != nil {
		t.Fatal(err)
	}
	if dropped != 2 {
		t.Errorf("dropped = %d, want 2", dropped)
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

// nothingSaved checks that the feed and the checkpoint are where they were.
func nothingSaved(t *testing.T, s, r *Store, before FeedRequest) {
	t.Helper()
	if rows, _ := readAll(t, r, before, 1000); len(rows) != 0 {
		t.Errorf("%d records were kept", len(rows))
	}
	list, _ := s.Tracked(context.Background())
	if list[0].Checkpoint != day.UnixNano() {
		t.Error("the checkpoint moved without its records")
	}
}

func TestARefusedMessageIsNotBlamedOnFields(t *testing.T) {
	s := open(t)
	r := reader(t)
	fresh(t)
	before := position(t, r)
	tr := add(t, s, "lys", "lys", "lys", "v1")

	b := fieldBatch(tr, 50, 10)
	b.Records[30].Attrs, b.Records[30].Message = nil, "a\x00b"
	_, err := s.SaveWithoutBadFields(context.Background(), b, day)
	if !IsBadData(err) {
		t.Fatalf("a message Postgres refuses should come back as bad data: %v", err)
	}
	nothingSaved(t, s, r, before)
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
	_, err := s.SaveWithoutBadFields(context.Background(), b, day)
	if err == nil || IsBadData(err) {
		t.Fatalf("err = %v, want a database error that isn't bad data", err)
	}
	nothingSaved(t, s, r, before)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.SaveWithoutBadFields(ctx, fieldBatch(tr, 50, 5), day); err == nil || IsBadData(err) {
		t.Fatalf("cancelled: err = %v", err)
	}
	nothingSaved(t, s, r, before)
}
