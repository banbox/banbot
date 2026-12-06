package entry

import (
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/strat"
)

func TestScriptTradeAuthorizerUsesPreAuthGuard(t *testing.T) {
	g, err := biz.OpenScriptPreAuthGuard(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	g.AllowRealAccount = func() bool { return true }
	g.Notify = func(map[string]interface{}) {}
	biz.InstallScriptPreAuth(g)
	t.Cleanup(func() { biz.InstallScriptPreAuth(nil); core.ResetKillSwitch("test"); g.Close() })

	req := strat.ScriptTradeRequest{Script: "s", Hash: "h", Account: "acc", Symbol: "BTC/USDT", Carrier: "js:s", Real: true, Notional: 40,
		Intent: script.Intent{Action: "enter", Side: "long"}}
	if _, err := scriptTradeAuthorizer(req); err == nil || !strings.Contains(err.Error(), "no_rule") {
		t.Fatalf("no rule must deny: %v", err)
	}
	if _, err := g.Create(biz.ScriptPreAuth{Script: "s", Hash: "h", Account: "acc", Symbols: []string{"BTC/USDT"}, MaxCost: 50,
		DailyMaxNotional: 60, DailyMaxCount: 2, ValidUntilMS: time.Now().Add(time.Hour).UnixMilli()}, "admin"); err != nil {
		t.Fatal(err)
	}
	release, err := scriptTradeAuthorizer(req)
	if err != nil || release == nil {
		t.Fatalf("allowed intent: %v", err)
	}
	if _, err := scriptTradeAuthorizer(req); err == nil || !strings.Contains(err.Error(), "daily_notional") {
		t.Fatalf("second entry exceeds the day: %v", err)
	}
	release() // the order was not queued: quota returns
	if _, err := scriptTradeAuthorizer(req); err != nil {
		t.Fatalf("after release: %v", err)
	}
	// paper accounts only honor the kill switch
	paper := req
	paper.Real = false
	if _, err := scriptTradeAuthorizer(paper); err != nil {
		t.Fatal(err)
	}
	core.TripKillSwitch("test", "admin")
	if _, err := scriptTradeAuthorizer(paper); err == nil {
		t.Fatal("kill switch must pause paper script trade too")
	}
	core.ResetKillSwitch("admin")
	if _, err := scriptTradeAuthorizer(paper); err == nil {
		t.Fatal("reset alone must not resume script trade")
	}
}
