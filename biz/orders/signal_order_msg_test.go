package orders

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

func signalTestOrder() *ormo.InOutOrder {
	return &ormo.InOutOrder{
		IOrder: &ormo.IOrder{Symbol: "BTC/USDT", Timeframe: "1h", Strategy: "s1", EnterTag: "long1", ExitTag: "tp",
			Leverage: 3, EnterAt: 1000, ExitAt: 2000},
		Enter: &ormo.ExOrder{OrderID: "e1", Side: "buy", Price: 100, Average: 101, Amount: 2, Filled: 2, Status: ormo.OdStatusClosed, Fee: 0.1, FeeType: "USDT", UpdateAt: 1500},
		Exit:  &ormo.ExOrder{OrderID: "x1", Side: "sell", Price: 110, Average: 109, Amount: 1, Filled: 1, Status: ormo.OdStatusClosed, Fee: 0.05, FeeType: "USDT", UpdateAt: 2500},
	}
}

func TestNewSignalOrderMsgLegs(t *testing.T) {
	od := signalTestOrder()
	enter, ok := NewSignalOrderMsg(od, true, "sec", 9, true)
	if !ok {
		t.Fatal("enter leg rejected")
	}
	if enter.LocalID != signalOrderBase(od)+"#enter" || enter.EntryLocalID != "" || enter.Tag != "long1" || enter.Side != "buy" ||
		enter.Timeframe != "1h" || enter.FeeAsset != "USDT" || enter.TradedAt != 1500 || enter.MaxDelaySecs != 9 ||
		enter.Cost != 202 || enter.Secret != "sec" || enter.Status != int32(ormo.OdStatusClosed) {
		t.Fatalf("enter: %+v", enter)
	}
	exit, ok := NewSignalOrderMsg(od, false, "sec", 0, true)
	if !ok {
		t.Fatal("exit leg rejected")
	}
	if exit.LocalID != signalOrderBase(od)+"#exit#2000" || exit.EntryLocalID != enter.LocalID || exit.Tag != "tp" || exit.Side != "sell" || exit.Filled != 1 || exit.TradedAt != 2500 {
		t.Fatalf("exit: %+v", exit)
	}
}

func TestNewSignalOrderMsgPartialExitsHaveDistinctIDs(t *testing.T) {
	od := signalTestOrder()
	part := signalTestOrder()
	part.ExitAt = 1800 // same Key() as the parent, different exit time
	a, _ := NewSignalOrderMsg(od, false, "s", 0, true)
	b, _ := NewSignalOrderMsg(part, false, "s", 0, true)
	if od.Key() != part.Key() || a.LocalID == b.LocalID {
		t.Fatalf("ids %q %q", a.LocalID, b.LocalID)
	}
}

func TestNewSignalOrderMsgSkips(t *testing.T) {
	od := signalTestOrder()
	if _, ok := NewSignalOrderMsg(od, true, "s", 0, false); ok {
		t.Fatal("non-live order must be skipped")
	}
	if _, ok := NewSignalOrderMsg(nil, true, "s", 0, true); ok {
		t.Fatal("nil order")
	}
	od.Enter.Status = ormo.OdStatusPartOK
	if _, ok := NewSignalOrderMsg(od, true, "s", 0, true); ok {
		t.Fatal("unfinished leg must be skipped")
	}
	od.Exit.Filled = 0
	if _, ok := NewSignalOrderMsg(od, false, "s", 0, true); ok {
		t.Fatal("unfilled leg must be skipped")
	}
	od.Exit = nil
	if _, ok := NewSignalOrderMsg(od, false, "s", 0, true); ok {
		t.Fatal("missing leg must be skipped")
	}
}

func TestResolveSignalMaxDelayPriority(t *testing.T) {
	od := signalTestOrder()
	if got := ResolveSignalMaxDelay(od, 0, 0); got != 0 {
		t.Fatalf("default %d", got)
	}
	if got := ResolveSignalMaxDelay(od, 0, 30); got != 30 {
		t.Fatalf("config %d", got)
	}
	if got := ResolveSignalMaxDelay(od, 20, 30); got != 20 {
		t.Fatalf("strategy %d", got)
	}
	od.SetInfo(SignalMaxDelayInfoKey, "10")
	if got := ResolveSignalMaxDelay(od, 20, 30); got != 10 {
		t.Fatalf("signal %d", got)
	}
	od.SetInfo(SignalMaxDelayInfoKey, float64(15)) // after a JSON reload
	if got := ResolveSignalMaxDelay(od, 20, 30); got != 15 {
		t.Fatalf("signal float %d", got)
	}
	od.SetInfo(SignalMaxDelayInfoKey, "bad")
	if got := ResolveSignalMaxDelay(od, 20, 30); got != 20 {
		t.Fatalf("invalid falls through %d", got)
	}
}

// CutPart bumps the remaining order's EnterAt (hence Key()); the entry leg id
// sent before the split must still match the later exit's entry_local_id.
func TestSignalLocalIDsSurvivePartialExitSplit(t *testing.T) {
	od := signalTestOrder()
	od.Enter.CreateAt = 900
	entryID := SignalEnterLocalID(od)
	od.EnterAt++ // what CutPart does to the parent
	od.ExitAt = 3000
	exit, ok := NewSignalOrderMsg(od, false, "s", 0, true)
	if !ok || exit.EntryLocalID != entryID {
		t.Fatalf("exit entry id %q, want %q", exit.EntryLocalID, entryID)
	}
	if enter, _ := NewSignalOrderMsg(od, true, "s", 0, true); enter.LocalID != entryID {
		t.Fatalf("entry id changed after split: %q vs %q", enter.LocalID, entryID)
	}
}

func TestNewSignalOrderMsgMarginMode(t *testing.T) {
	od := signalTestOrder()
	msg, _ := NewSignalOrderMsg(od, true, "s", 0, true)
	if msg.MarginMode != "" {
		t.Fatalf("undeclared must be empty: %q", msg.MarginMode)
	}
	for in, want := range map[string]string{"isolated": "isolated", " Cross ": "cross", "CROSSED": "cross", "portfolio": "", "": ""} {
		od.Info = map[string]interface{}{SignalMarginModeInfoKey: in}
		msg, _ = NewSignalOrderMsg(od, true, "s", 0, true)
		if msg.MarginMode != want {
			t.Fatalf("%q -> %q want %q", in, msg.MarginMode, want)
		}
	}
}

func TestSignalOrderLocalIDIncludesSid(t *testing.T) {
	a, b := signalTestOrder(), signalTestOrder()
	a.Sid, b.Sid = 11, 12
	if SignalEnterLocalID(a) == SignalEnterLocalID(b) || SignalExitLocalID(a) == SignalExitLocalID(b) {
		t.Fatalf("the same symbol of two markets shares a local_id: %q", SignalEnterLocalID(a))
	}
	b.Sid = 11
	if SignalEnterLocalID(a) != SignalEnterLocalID(b) {
		t.Fatal("the local_id of one instrument must be stable")
	}
}
