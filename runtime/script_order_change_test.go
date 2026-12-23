package runtime

import (
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormo"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/strat"

	ctl "github.com/banbox/banbot/biz/control"
)

func TestAnExitOfAnEntryThatNeverFilledIsARejectedEntry(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 3, Symbol: "BTC/USDT", ExitTag: "fatal_err"}, Enter: &ormo.ExOrder{Amount: 1},
		Info: map[string]any{"reject_code": "venue_minimum"}}
	change, pos := orderChange(od, strat.OdChgExitFill)
	if change != scriptsignal.OrderEnterRejected || pos.Reason != "venue_minimum" || pos.ID != 3 || pos.Amount != 0 {
		t.Fatalf("%s %+v", change, pos)
	}
	od.Enter.Filled = 1
	if change, pos = orderChange(od, strat.OdChgExitFill); change != scriptsignal.OrderExitFill || pos.Reason != "" {
		t.Fatalf("%s %+v", change, pos)
	}
	if change, _ = orderChange(od, strat.OdChgEnter); change != "" {
		t.Fatal(change)
	}
}

// script_activate starts a script that only has onTick or onOrder.
func TestScriptActivateTickAndOrderTriggers(t *testing.T) {
	e := newSigEnv(t)
	defer func() { e.sig.Stop() }()
	hash := e.put(`const meta={name:'sig',slot:'signal',capabilities:['notify','query']};
function onTick(ctx){ ctx.notify('info','tick '+ctx.symbol); }
function onOrder(ctx){}`)
	req := ctl.RemoteScript{ID: "sig", Hash: hash, Pairs: []string{"BTC/USDT"}}
	if err := e.run(ctl.RemoteActionScriptActivate, req); err == nil {
		t.Fatal("activation without the triggers accepted")
	}
	time.Sleep(2 * ctl.RemoteScriptControlGap)
	req.TickMS, req.OrderEvents = 1000, []string{scriptsignal.OrderEnterRejected}
	if err := e.run(ctl.RemoteActionScriptActivate, req); err != nil {
		t.Fatal(err)
	}
	e.waitText("tick BTC/USDT")
	info, ok := e.sig.Info("sig")
	if !ok || info.TickMS != 1000 || len(info.OrderEvents) != 1 {
		t.Fatalf("%+v", info)
	}
}
