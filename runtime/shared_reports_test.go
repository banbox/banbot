package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/strat"
)

type reportRuntimeAdapter struct {
	*faccount.PaperAdapter
	input  chan accountpkg.BanexgStreamReport
	joined chan struct{}
	starts atomic.Int64
	closed atomic.Bool
}

func (a *reportRuntimeAdapter) Reports(ctx context.Context) (<-chan accountpkg.BanexgStreamReport, error) {
	a.starts.Add(1)
	output := make(chan accountpkg.BanexgStreamReport, 4)
	go func() {
		defer close(output)
		defer close(a.joined)
		for {
			select {
			case <-ctx.Done():
				return
			case report := <-a.input:
				select {
				case output <- report:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return output, nil
}
func (a *reportRuntimeAdapter) Close() error {
	select {
	case <-a.joined:
		a.closed.Store(true)
		return nil
	default:
		return errors.New("private source closed before join")
	}
}

func TestSharedAccountPrivateStreamAndEmergencyFunding(t *testing.T) {
	var adapter *reportRuntimeAdapter
	f := newSharedTriggerFixtureWithAdapter(t, func(p *faccount.PaperAdapter) ledger.ExecutionAdapter {
		adapter = &reportRuntimeAdapter{PaperAdapter: p, input: make(chan accountpkg.BanexgStreamReport, 4), joined: make(chan struct{})}
		return adapter
	})
	f.entry(t, &strat.EnterReq{Tag: "funding", Amount: 1})
	account := f.rt.SharedExecution()
	i := f.bridge.Instruments["BTC"]
	event := store.FundingSettlement{ID: "settlement", Instrument: i, Mark: dnum.NewFromInt(100), Rate: dnum.RequireFromString("0.01"), AccountAmount: dnum.RequireFromString("-1.2"), AtMS: 101}
	if applied, err := account.ApplyFunding(event); err != nil || !applied {
		t.Fatal(applied, err)
	}
	snap, _ := account.Snapshot(context.Background())
	if snap.AccountSettledCash.String() != "998.8" || snap.SyntheticStrategyCash["ts"].String() != "999" || snap.UnassignedCash.String() != "-0.2" {
		t.Fatal("authoritative funding discrepancy not isolated", snap)
	}
	if applied, err := account.ApplyFunding(event); err != nil || applied {
		t.Fatal("funding duplicated", applied, err)
	}
	external := store.ExternalPositionEvent{ID: "manual", Kind: ledger.ExternalCashChange, Instrument: i, Side: ledger.Buy, Steps: 2, Price: dnum.NewFromInt(100), AtMS: 102}
	if applied, err := account.ApplyExternalPosition(external); err != nil || !applied {
		t.Fatal(applied, err)
	}
	snap, _ = account.Snapshot(context.Background())
	if !snap.RiskFrozen || snap.Lots[0].SignedSteps != 10 || len(snap.ExternalPositions) != 1 || snap.ExternalPositions[0].SignedSteps != 2 {
		t.Fatal("manual trade stole strategy attribution", snap)
	}
	event.ID = "late"
	if _, err := account.ApplyFunding(event); err == nil {
		t.Fatal("late settlement used changed actual ownership")
	}
	external.ID = "forced"
	external.Kind = ledger.Liquidation
	external.Side = ledger.Sell
	external.Steps = 1
	external.AtMS = 103
	if _, err := account.ApplyExternalPosition(external); err != nil {
		t.Fatal(err)
	}
	snap, _ = account.Snapshot(context.Background())
	if !snap.RiskFrozen || snap.Lots[0].SignedSteps != 10 || snap.ExternalPositions[0].SignedSteps != 1 {
		t.Fatal("forced liquidation guessed TS lot", snap)
	}
	if err := account.StartReports(); err != nil {
		t.Fatal(err)
	}
	if err := account.StartReports(); err != nil {
		t.Fatal(err)
	}
	failures, err := account.ReportErrors()
	if err != nil {
		t.Fatal(err)
	}
	adapter.input <- accountpkg.BanexgStreamReport{UnassignedExchangeID: "venue-manual", Err: errors.New("unmatched identity")}
	select {
	case err := <-failures:
		if err == nil {
			t.Fatal("missing report error")
		}
	case <-time.After(time.Second):
		t.Fatal("unknown private report was swallowed")
	}
	if adapter.starts.Load() != 1 {
		t.Fatal("multiple private streams", adapter.starts.Load())
	}
	f.process.Close()
	if !adapter.closed.Load() {
		t.Fatal("source and report worker were not joined before adapter close")
	}
	if err := account.CashEvent(ledger.CashEvent{ID: "after-close", Kind: ledger.ExternalCashChange}); err == nil {
		t.Fatal("account mutated after process close")
	}
}
