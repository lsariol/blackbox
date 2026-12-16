package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// FeedState is the feed's position bookkeeping, as one snapshot has it.
type FeedState struct {
	Epoch          string
	EpochStartedAt time.Time
	Committed      int64 // every record up to here is committed or never will be
	Evicted        int64 // the highest record id deleted in this epoch, or a conservative stand-in
	AttrsDropped   int64 // records saved without their fields in this epoch
	AttrsDroppedAt *time.Time
	Refused        int64 // records not stored at all in this epoch, each a record_refused gap
	RefusedAt      *time.Time
	Oldest         *time.Time // the oldest retained record's time; nil when there are none
	Restored       bool       // written in another database: a restored dump, until the next insert starts a new epoch
}

// FeedRequest is where a feed read starts; Epoch "" means a reader with no position yet.
type FeedRequest struct {
	Epoch string
	After int64
	Limit int
}

// FeedPage is what one feed read scanned.
type FeedPage struct {
	State FeedState
	Last  int64 // the last record handed to the callback, or After when none was
	More  bool  // rows after Last were left for the next read
}

// FeedConflict refuses a position from another epoch, from ahead of the database, or a read of a restored database.
type FeedConflict struct {
	Code  string // one of the Conflict codes
	State FeedState
}

func (e *FeedConflict) Error() string {
	return "feed: " + e.Code
}

// Feed conflict codes.
const (
	ConflictEpoch    = "epoch_mismatch"
	ConflictAhead    = "cursor_ahead"
	ConflictRestored = "restore_pending" // every read, until the next insert starts a new epoch
)

// Feed hands each record after req.After, in id order, to take until it returns false, from one snapshot.
func (s *Store) Feed(ctx context.Context, req FeedRequest, take func(Row) bool) (FeedPage, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return FeedPage{}, fmt.Errorf("database: reading the feed: %w", err)
	}
	defer tx.Rollback(context.Background())

	var st FeedState
	err = tx.QueryRow(ctx, `
		SELECT epoch::text, epoch_started_at, committed_highwater, evicted_highwater,
		       attrs_dropped_records, attrs_dropped_at, records_refused, records_refused_at,
		       (SELECT MIN(ts) FROM blackbox.records), database_identity <> blackbox.feed_identity()
		  FROM blackbox.feed_state`).Scan(&st.Epoch, &st.EpochStartedAt, &st.Committed, &st.Evicted,
		&st.AttrsDropped, &st.AttrsDroppedAt, &st.Refused, &st.RefusedAt, &st.Oldest, &st.Restored)
	if errors.Is(err, pgx.ErrNoRows) {
		return FeedPage{}, errors.New("database: the feed has no state row: blackbox-collector's migrations make it; check its log")
	}
	if err != nil {
		return FeedPage{}, fmt.Errorf("database: reading the feed's state: %w", err)
	}
	st.EpochStartedAt = st.EpochStartedAt.UTC()
	st.AttrsDroppedAt = utcPtr(st.AttrsDroppedAt)
	st.RefusedAt = utcPtr(st.RefusedAt)
	st.Oldest = utcPtr(st.Oldest)

	switch {
	// Positions from before a restore would point at other lines, and this epoch is about to end.
	case st.Restored:
		return FeedPage{}, &FeedConflict{Code: ConflictRestored, State: st}
	case req.Epoch != "" && req.Epoch != st.Epoch:
		return FeedPage{}, &FeedConflict{Code: ConflictEpoch, State: st}
	case req.After > st.Committed:
		return FeedPage{}, &FeedConflict{Code: ConflictAhead, State: st}
	}

	page := FeedPage{State: st, Last: req.After}
	rows, err := tx.Query(ctx, "SELECT "+rowColumns+`, r.attrs_dropped FROM blackbox.records r
		JOIN blackbox.containers c ON c.id = r.container_id
		WHERE r.id > $1 AND r.id <= $2
		ORDER BY r.id LIMIT $3`, req.After, st.Committed, req.Limit+1)
	if err != nil {
		return FeedPage{}, fmt.Errorf("database: reading the feed: %w", err)
	}
	defer rows.Close()
	taken := 0
	for rows.Next() {
		if taken == req.Limit {
			page.More = true
			break
		}
		var r Row
		err := rows.Scan(&r.ID, &r.Time, &r.Project, &r.Service, &r.Container, &r.Image, &r.Version,
			&r.Stream, &r.Level, &r.Format, &r.Message, &r.Attrs, &r.Truncated, &r.Redacted, &r.AttrsDropped)
		if err != nil {
			return FeedPage{}, fmt.Errorf("database: reading the feed: %w", err)
		}
		r.Time = r.Time.UTC()
		if !take(r) {
			page.More = true
			break
		}
		page.Last, taken = r.ID, taken+1
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return FeedPage{}, fmt.Errorf("database: reading the feed: %w", err)
	}
	// Every row up to the highwater was seen, and later commits get higher ids: skip the holes too.
	if !page.More {
		page.Last = st.Committed
	}
	return page, nil
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}
