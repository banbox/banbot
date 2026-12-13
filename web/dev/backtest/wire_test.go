package backtest

import (
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/btops"
	"github.com/banbox/banbot/web/workspace/report"
)

// The wire shapes the tests send and decode are those of workspace/btops and workspace/report.
type (
	btBatchOut struct {
		IDs []int64 `json:"ids"`
	}
	artifactGridIn        = artifact.GridArgs
	artifactBatchLookupIn = artifact.BatchLookupArgs
	artifactRerunIn       = artifact.RerunArgs
	btLogOut              = report.LogOut
	btOrdersOut           = report.OrdersOut
	btOrderSummaryOut     = report.SummaryOut
	backtestSignalPage    = report.SignalsOut
	artifactBatchIn       = artifact.BatchArgs
	factorTimelineOut     = btops.FactorTimelineOut
	btSignalsIn           struct {
		report.SignalsArgs
		op.PageIn
	}
	btOrdersIn struct {
		report.OrdersArgs
		op.PageIn
	}
)
