package runtime

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

type staticWallets struct{}

func (staticWallets) GetSummary(string) (float64, float64, float64) { return 1, 2, 3 }

// The bot's wallet command of an execution account answers from its ledger, not from the venue wallet.
func TestNotificationWalletsReadExecutionLedger(t *testing.T) {
	f := newHubTSFixture(t, nil)
	if od, e := f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "open", Tag: "x"}); e != nil || od == nil {
		t.Fatal(od, e)
	}
	f.awaitFillsApplied(t)
	wallets := ledgerWallets{deps: f.rt.BizDeps(), wallets: staticWallets{}}
	total, available, profit := wallets.GetSummary("default")
	job := tsMetricsJob(f.rt)
	if total != job.Wallet().Equity() || available != job.Wallet().Available() || available >= total {
		t.Fatalf("total %v available %v, ledger %v %v", total, available, job.Wallet().Equity(), job.Wallet().Available())
	}
	if math.IsNaN(profit) {
		t.Fatal("open profit of a priced position is unknown")
	}
	// without an execution account the venue wallet answers
	legacy := ledgerWallets{deps: &biz.RuntimeDeps{}, wallets: staticWallets{}}
	if a, b, c := legacy.GetSummary("default"); a != 1 || b != 2 || c != 3 {
		t.Fatal(a, b, c)
	}
}
