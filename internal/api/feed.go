package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lsariol/blackbox/internal/store"
)

const (
	// FeedVersion is the feed's wire contract; it changes only with a new path or cursor prefix.
	FeedVersion = "v1"

	defaultFeedLimit = 1000
	maxFeedLimit     = 1000

	// maxFeedBytes caps a page's records, serialized; a page always holds at least one.
	maxFeedBytes = 4 << 20

	// maxCursor is the longest cursor accepted; the API's are under 80 characters.
	maxCursor = 200

	// feedCursorPrefix versions the cursor's contents.
	feedCursorPrefix = "f1"
)

// Coverage states.
const (
	CoverageComplete = "complete_within_retention"
	CoverageGap      = "retention_gap_possible"
)

// FeedRecord is a record as the feed sends it: the search's shape plus attrs_dropped.
type FeedRecord struct {
	Record
	AttrsDropped bool `json:"attrs_dropped"` // its fields were refused by Postgres and not stored
}

// FeedAnswer is one page of the feed.
type FeedAnswer struct {
	Records    []json.RawMessage `json:"records"` // FeedRecords, oldest position first
	NextCursor string            `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
	Coverage   Coverage          `json:"coverage"`
}

// Coverage says what a page can promise about the records between the request's cursor and next_cursor.
type Coverage struct {
	State                string     `json:"state"`
	Epoch                string     `json:"epoch"`
	RetentionGapPossible bool       `json:"retention_gap_possible"`
	OldestAvailable      *time.Time `json:"oldest_available_ts"`
}

// FeedError is a refused feed request; Epoch is set on a 409.
type FeedError struct {
	Error string  `json:"error"`
	Code  string  `json:"code"`
	Epoch *string `json:"epoch,omitempty"`
}

// feedCursor is a position in one epoch: every record up to Position has been delivered.
type feedCursor struct {
	Epoch    string
	Position int64
}

func encodeFeedCursor(c feedCursor) string {
	return base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, "%s:%s:%d", feedCursorPrefix, c.Epoch, c.Position))
}

func decodeFeedCursor(s string) (feedCursor, error) {
	if len(s) > maxCursor {
		return feedCursor{}, errors.New("too long")
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return feedCursor{}, err
	}
	parts := strings.Split(string(raw), ":")
	if len(parts) != 3 || parts[0] != feedCursorPrefix || !validEpoch(parts[1]) {
		return feedCursor{}, errors.New("not a feed cursor")
	}
	pos, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || pos < 0 || strconv.FormatInt(pos, 10) != parts[2] {
		return feedCursor{}, errors.New("bad position")
	}
	return feedCursor{Epoch: parts[1], Position: pos}, nil
}

// validEpoch accepts a lowercase UUID, as Postgres writes them.
func validEpoch(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, r := range s {
		switch {
		case i == 8 || i == 13 || i == 18 || i == 23:
			if r != '-' {
				return false
			}
		case (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f'):
		default:
			return false
		}
	}
	return true
}

// parseFeedRequest reads the feed's parameters; code and reason say what's wrong with them.
func parseFeedRequest(v url.Values) (req store.FeedRequest, code, reason string) {
	for key, values := range v {
		if key != "cursor" && key != "limit" {
			return req, "invalid_request", fmt.Sprintf("unknown parameter %q: the feed takes cursor and limit", key)
		}
		if len(values) > 1 {
			return req, "invalid_request", fmt.Sprintf("%s can be given once", key)
		}
	}
	req.Limit = defaultFeedLimit
	if l := v.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > maxFeedLimit {
			return req, "invalid_request", fmt.Sprintf("limit must be a number from 1 to %d", maxFeedLimit)
		}
		req.Limit = n
	}
	if v.Has("cursor") {
		c, err := decodeFeedCursor(v.Get("cursor"))
		if err != nil {
			return req, "invalid_cursor", "cursor isn't one this feed gave out: pass next_cursor exactly as it came, or leave cursor out to start from the oldest record"
		}
		req.Epoch, req.After = c.Epoch, c.Position
	}
	return req, "", ""
}

// feed is /v1/log-feed: every retained record once, in the order it was committed.
func (s *Server) feed(w http.ResponseWriter, r *http.Request) {
	req, code, reason := parseFeedRequest(r.URL.Query())
	if reason != "" {
		writeJSON(w, http.StatusBadRequest, FeedError{Error: reason, Code: code})
		return
	}
	s.withDB(w, r, func(ctx context.Context, db Reader) (any, error) {
		var records []json.RawMessage
		size := 0
		var encodeErr error
		page, err := db.Feed(ctx, req, func(row store.Row) bool {
			b, err := json.Marshal(FeedRecord{Record: toRecord(row), AttrsDropped: row.AttrsDropped})
			if err != nil {
				encodeErr = err
				return false
			}
			if len(records) > 0 && size+len(b)+1 > maxFeedBytes {
				return false
			}
			records, size = append(records, b), size+len(b)+1
			return true
		})
		if err == nil {
			err = encodeErr
		}
		if err != nil {
			return nil, err
		}
		if records == nil {
			records = []json.RawMessage{}
		}
		gap := page.State.Evicted > req.After
		state := CoverageComplete
		if gap {
			state = CoverageGap
		}
		return FeedAnswer{
			Records:    records,
			NextCursor: encodeFeedCursor(feedCursor{Epoch: page.State.Epoch, Position: page.Last}),
			HasMore:    page.More,
			Coverage: Coverage{State: state, Epoch: page.State.Epoch, RetentionGapPossible: gap,
				OldestAvailable: page.State.Oldest},
		}, nil
	})
}

// restoreRetry is how long a reader waits for a restored database's new epoch: the collector writes every few seconds.
const restoreRetry = "10"

// feedConflictAnswer explains a refused position: what happened, and what the reader does now.
func feedConflictAnswer(c *store.FeedConflict) (int, FeedError) {
	epoch := c.State.Epoch
	switch c.Code {
	case store.ConflictRestored:
		return http.StatusServiceUnavailable, FeedError{Code: c.Code, Error: "Blackbox's database was restored from a backup, and the feed starts a new epoch with the next line it saves. " +
			"Keep your cursor and retry later: it then answers epoch_mismatch, and you start again without one"}
	case store.ConflictEpoch:
		return http.StatusConflict, FeedError{Code: c.Code, Epoch: &epoch, Error: "this cursor is from another feed epoch: Blackbox's database was restored or its order reset, so old positions mean nothing now. " +
			"Start again without a cursor, keep positions only with the new epoch, and expect records you've already processed to come again"}
	default:
		return http.StatusConflict, FeedError{Code: c.Code, Epoch: &epoch, Error: "this cursor is ahead of the feed: Blackbox's database went back in time, probably restored from a backup without a new epoch. " +
			"Keep your cursor and retry later: Blackbox's operator has to start a new epoch, and then this answers epoch_mismatch"}
	}
}
