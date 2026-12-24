package trader

import (
	"testing"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// A bar callback that fails on a transient venue or Hub failure does not end a live run; a backtest and a failure
// retrying cannot help still do.
func TestToleratesTransientFailuresOfALiveRunOnly(t *testing.T) {
	trader, deps := explicitTraderForTest(t)
	job := &strat.StratJob{Account: "default", Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "s"}}}
	for _, tc := range []struct {
		mode core.Mode
		err  *errs.Error
		kept bool
	}{
		{core.ModeLive, errs.NewMsg(errs.CodeNetFail, "unexpected EOF"), false},
		{core.ModeLive, errs.New(core.ErrRunTime, exacct.ErrHubOperationFailed), false},
		{core.ModeLive, errs.NewMsg(errs.CodeUnauthorized, "401"), true},
		{core.ModeLive, errs.NewMsg(core.ErrBadConfig, "undeclared symbol"), true},
		{core.ModeBacktest, errs.NewMsg(errs.CodeNetFail, "unexpected EOF"), true},
	} {
		deps.Core.SetMode(tc.mode)
		got := tc.err
		trader.tolerate(job, "orders", &got)
		if (got != nil) != tc.kept {
			t.Fatalf("%s %v: got %v", tc.mode, tc.err, got)
		}
	}
}
