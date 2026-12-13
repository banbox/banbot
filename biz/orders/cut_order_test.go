package orders

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type badSymbolExchange struct{ banexg.BanExchange }

func (badSymbolExchange) PriceSymbolParts(string) ([4]string, *errs.Error) {
	return [4]string{}, errs.NewMsg(errs.CodeRunTime, "bad symbol")
}

func TestCutOrderSkipsWalletSplitWhenSymbolPartsFail(t *testing.T) {
	mgr := &SimBroker{EntryGate: EntryGate{Account: "a", RuntimeCore: &core.State{}}, Markets: exgmarket.MarketsOf(badSymbolExchange{})}
	od := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 1, Symbol: "BAD", Strategy: "s"},
		Enter:  &ormo.ExOrder{Amount: 2},
	}
	part := mgr.CutOrder(od, 0.5, 0)
	if part == nil || part.Enter == nil || part.Enter.Amount != 1 {
		t.Fatalf("part = %+v", part)
	}
	if mgr.Wallet != nil {
		t.Fatal("wallet split must be skipped without base/quote")
	}
}

func TestCloseAccOrdersMissingManagerReturnsError(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}}
	for name, state := range map[string]*biz.TradingState{"no manager": biz.NewTradingState(), "no runtime": nil} {
		ok, fail, err := biz.CloseAccOrders(state, "none", []*ormo.InOutOrder{od}, nil)
		if err == nil || ok != 0 || fail != 1 {
			t.Fatalf("%s: got %d %d %v", name, ok, fail, err)
		}
	}
}
