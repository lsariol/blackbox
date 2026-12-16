package collector

import (
	"context"
	"time"

	"github.com/lsariol/blackbox/internal/store"
)

// SaveWithoutBadFields is only reached after a refusal, which the plain fake never gives.
func (s *fakeStore) SaveWithoutBadFields(ctx context.Context, b store.Batch, now time.Time) (int, error) {
	return 0, s.Save(ctx, b, now)
}
