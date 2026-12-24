package live

import (
	"net/http"
	"testing"

	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
)

// A bot with a working API but a silent feed must show it: the status carries the age of the last closed bar
// and of the last feed message of the account, and bot_info no longer reports an empty "last active".
func TestStatusReportsFeedAgePerAccount(t *testing.T) {
	m, alpha, _, _ := multiAccountFixture(t, "dry_run")
	const end = int64(1_700_000_000_000)
	alpha.deps.Clock.SetTimeMS(end + 90_000)
	att := &Attachment{server: m.server, member: m.server.members["alpha"]}
	att.PublishSeries(&spider.SeriesMsg{Sid: 1, NotifySeries: spider.NotifySeries{TFSecs: 60, Rows: []*orm.DataSeries{{Sid: 1, TimeMS: end - 60_000, EndMS: end, Closed: true}}}})
	alpha.deps.Clock.SetTimeMS(end + 200_000)

	status := func(user, account string) map[string]any {
		t.Helper()
		code, out := m.call(http.MethodGet, "/api/bot/exec_status", user, account, nil)
		if code != http.StatusOK {
			t.Fatalf("%s status = %d %v", account, code, out)
		}
		feed, ok := out["feed"].(map[string]any)
		if !ok {
			t.Fatalf("%s: no feed in %v", account, out)
		}
		return feed
	}
	feed := status("alice", "alpha")
	for key, want := range map[string]float64{"last_bar_ms": float64(end), "expected_bar_ms": float64(end),
		"last_bar_age_ms": 200_000, "heartbeat_age_ms": 110_000} {
		if feed[key] != want {
			t.Errorf("alpha feed %s = %v, want %v", key, feed[key], want)
		}
	}
	if other := status("bob", "beta"); other["last_bar_ms"] != nil || other["heartbeat_ms"] != nil {
		t.Errorf("beta sees alpha's feed: %v", other)
	}
	code, info := m.call(http.MethodGet, "/api/bot/bot_info", "alice", "alpha", nil)
	if code != http.StatusOK || info["lastProcess"] != float64(end+90_000) {
		t.Errorf("alpha bot_info = %d %v", code, info)
	}
}
