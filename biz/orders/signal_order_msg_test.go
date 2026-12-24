package orders

import (
	"encoding/json"
	"strconv"
	"testing"

	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm"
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

// TestSignalOrderMsgGoldenJSON pins the wire shape: the version-1 fields keep their names, order and values; the
// instrument fields are only ever appended.
func TestSignalOrderMsgGoldenJSON(t *testing.T) {
	od := signalTestOrder()
	od.Sid = 42
	msg, ok := NewSignalOrderMsg(od, true, "sec", 9, true)
	if !ok {
		t.Fatal("enter leg rejected")
	}
	ApplySignalInstrument(msg, &orm.Instrument{Scope: "XSHG", Asset: "stock", Kind: "spot", Base: "600000", Quote: "CNY", Multiplier: 1}, "cn", "binance")
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	base := signalOrderBase(od)
	want := `{"secret":"sec","local_id":"` + base + `#enter","order_id":"e1","entry_local_id":"","symbol":"BTC/USDT",` +
		`"timeframe":"1h","side":"buy","is_short":false,"leverage":3,"margin_mode":"","strategy":"s1","tag":"long1",` +
		`"max_delay_secs":9,"price":100,"amount":2,"filled":2,"average":101,"cost":202,"fee":0.1,"fee_asset":"USDT",` +
		`"status":` + strconv.Itoa(int(ormo.OdStatusClosed)) + `,"traded_at":1500,` +
		`"sid":42,"market":"cn","venue":"binance","asset":"stock","kind":"spot","scope":"XSHG","base":"600000",` +
		`"quote":"CNY","multiplier":1,"signal_version":4,` +
		`"is_exit":false,"position_side":"long"}`
	if string(raw) != want {
		t.Fatalf("json drift:\n got %s\nwant %s", raw, want)
	}
	// Unknown instrument: identity fields stay empty, sid and version are still set.
	bare, _ := NewSignalOrderMsg(od, true, "sec", 9, true)
	ApplySignalInstrument(bare, nil, "", "")
	if bare.Sid != 42 || bare.SignalVersion != notify.SignalVersion || bare.Asset != "" || bare.Market != "" {
		t.Fatalf("bare: %+v", bare)
	}
}

// TestSignalOrderMsgLegIntent: the engine states the role of each leg itself; the exit of a short position (a
// buy in one-way, hedge and margin markets) and the sell of a spot long are both reduce-only exit legs.
func TestSignalOrderMsgLegIntent(t *testing.T) {
	for _, tc := range []struct {
		name  string
		short bool
		side  string // side of the exit leg
		pos   string
	}{
		{"spot_or_oneway_long", false, "sell", "long"},
		{"oneway_or_hedge_short", true, "buy", "short"},
	} {
		od := signalTestOrder()
		od.Short = tc.short
		od.Exit.Side = tc.side
		enter, ok := NewSignalOrderMsg(od, true, "s", 0, true)
		if !ok || enter.IsExit || enter.PositionSide != tc.pos || enter.SignalVersion != notify.SignalVersion {
			t.Fatalf("%s enter: %+v", tc.name, enter)
		}
		exit, ok := NewSignalOrderMsg(od, false, "s", 0, true)
		if !ok || !exit.IsExit || exit.PositionSide != tc.pos || exit.Side != tc.side {
			t.Fatalf("%s exit: %+v", tc.name, exit)
		}
	}
}

// TestSignalOrderMsgUnit: quantities of a linear crypto contract are base units, so their unit is worth 1 whatever a
// catalog row states (rows written before the base-unit rule carry the venue's contract size).
func TestSignalOrderMsgUnit(t *testing.T) {
	for _, tc := range []struct {
		ins  orm.Instrument
		want float64
	}{
		{orm.Instrument{Asset: "crypto", Kind: orm.KindPerp, Multiplier: 1000}, 1},
		{orm.Instrument{Asset: "crypto", Kind: orm.KindFuture, Multiplier: 0.01}, 1},
		{orm.Instrument{Asset: "crypto", Kind: orm.KindPerp, Inverse: true, Multiplier: 100}, 100},
		{orm.Instrument{Asset: "future", Kind: orm.KindFuture, Multiplier: 10}, 10},
	} {
		msg := &notify.SignalOrderMsg{}
		ApplySignalInstrument(msg, &tc.ins, "", "")
		if msg.Multiplier != tc.want {
			t.Errorf("%+v: multiplier %v, want %v", tc.ins, msg.Multiplier, tc.want)
		}
	}
}
