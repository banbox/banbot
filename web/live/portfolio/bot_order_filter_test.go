package portfolio

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
)

func TestBotOrderFilter(t *testing.T) {
	f := newBotOrderFilter(BotOrderArgs{Status: "open", Dirt: "long", Symbols: "A,B"}, false)
	if f.status != 1 || f.dirt != core.OdDirtLong || len(f.symbols) != 2 ||
		f.minStatus != ormo.InOutStatusPartEnter || f.maxStatus != ormo.InOutStatusPartExit {
		t.Fatalf("open filter: %+v", f)
	}
	if f := newBotOrderFilter(BotOrderArgs{Status: "active"}, false); f.status != 0 {
		t.Fatal("active is a scoped-only status")
	}
	if f := newBotOrderFilter(BotOrderArgs{Status: "active"}, true); f.status != 1 {
		t.Fatal("scoped active reads open orders")
	}
	if f := newBotOrderFilter(BotOrderArgs{Status: "his"}, false); f.status != 2 {
		t.Fatal("history status")
	}
	if f := newBotOrderFilter(BotOrderArgs{Status: "wait"}, false); f.minStatus != ormo.InOutStatusInit || f.maxStatus != ormo.InOutStatusInit {
		t.Fatalf("wait range: %+v", f)
	}
}

func TestBotOrderFilterMatchesOpen(t *testing.T) {
	f := newBotOrderFilter(BotOrderArgs{Dirt: "short", Symbols: "A"}, false)
	data := BotOrderArgs{Strategy: "s"}
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}}
	od.Strategy, od.Symbol, od.Short = "s", "A", true
	if !f.matchesOpen(od, data) {
		t.Fatal("matching short order rejected")
	}
	od.Symbol = "B"
	if f.matchesOpen(od, data) {
		t.Fatal("symbol filter ignored")
	}
	od.Symbol, od.Short = "A", false
	if f.matchesOpen(od, data) {
		t.Fatal("direction filter ignored")
	}
	if f.matchesOpen(nil, data) {
		t.Fatal("nil order matched")
	}
}
