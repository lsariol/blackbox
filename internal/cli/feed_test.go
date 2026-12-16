package cli

import (
	"context"
	"strings"
	"testing"

	"github.com/lsariol/blackbox/internal/api"
)

func TestStatusShowsTheFeed(t *testing.T) {
	st := api.StatusAnswer{Version: ptr("v0.0.0"), HeartbeatAt: &now, LastSavedAt: &now, MaxBytes: 1 << 30,
		Feed: &api.FeedStatus{Epoch: "3f0c9a52-7d1e-4b8a-9c2f-5e6d7a8b9c0d", EpochStartedAt: now}}
	o, e, err := exec(t, &fakeAPI{status: st}, "status")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(o, "epoch 3f0c9a52-7d1e-4b8a-9c2f-5e6d7a8b9c0d") || strings.Contains(o, "Fields lost") || e != "" {
		t.Errorf("%s / %s", o, e)
	}

	st.AttrsDropped24h = 3
	o, _, err = exec(t, &fakeAPI{status: st}, "status")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(o, "Fields lost:") || !strings.Contains(o, "3 lines in the last 24 h") {
		t.Errorf("%s", o)
	}

	st.Feed.RestorePending = true
	st.Attention = []string{"the database was restored: the feed refuses readers until the collector saves a line and starts a new epoch"}
	o, e, err = exec(t, &fakeAPI{status: st}, "status")
	if err == nil || !strings.Contains(o, "restored: a new epoch starts with the next line") || !strings.Contains(e, "Needs attention: the database was restored") {
		t.Errorf("%v: %s / %s", err, o, e)
	}
}

func TestOptionalConsumerIsOffNotMissing(t *testing.T) {
	o, e := capture(t)
	c := New(Options{Consumers: func() []api.ConsumerInfo {
		return []api.ConsumerInfo{
			{Name: "cli", Key: "BLACKBOX_CLI_TOKEN", Scopes: []string{"logs:read"}, Token: "present"},
			{Name: "wake", Key: "SHARED_BLACKBOX_WAKE_TOKEN", Scopes: []string{"feed:read", "status:read"}, Token: "off", Optional: true},
		}
	}})
	if err := c.Exec(context.Background(), []string{"consumers"}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(o.String(), "feed:read, status:read") || !strings.Contains(e.String(), `"wake" is off until SHARED_BLACKBOX_WAKE_TOKEN is set`) {
		t.Errorf("%s / %s", o, e)
	}
	if strings.Contains(e.String(), "!") {
		t.Errorf("an optional consumer that's off is no warning: %s", e)
	}
}
