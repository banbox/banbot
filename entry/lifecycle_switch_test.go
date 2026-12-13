package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/ledger"
)

// Robot lifecycle journals follow the session's explicit Process input, not the process environment.
func TestRobotLifecycleFollowsProcessOption(t *testing.T) {
	t.Setenv("BANBOT_LIFECYCLE", "off")
	snapshot := config.WrapSpec(&config.Config{Name: "bot", Env: "prod"}, t.TempDir())
	account := ledger.AccountKey{Account: "main"}
	on := &explicitEntrySession{}
	journal := on.openRobotLifecycle(snapshot, account)
	if journal == nil {
		t.Fatal("journal not opened by default")
	}
	off := &explicitEntrySession{noLifecycle: true}
	if off.openRobotLifecycle(snapshot, account) != nil {
		t.Fatal("--no-lifecycle ignored")
	}
}
