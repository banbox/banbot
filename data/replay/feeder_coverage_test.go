package replay

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func TestExplicitSeriesFeederRequiresRuntimeState(t *testing.T) {
	exs := &orm.Instrument{ID: 1, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	if feeder, err := data.NewSeriesFeeder(nil, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("nil runtime dependencies returned feeder=%v err=%v", feeder, err)
	}
	if feeder, err := data.NewSeriesFeeder(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("missing strategy state returned feeder=%v err=%v", feeder, err)
	}
	if feeder, err := NewDBSeriesFeeder(nil, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("nil historical runtime dependencies returned feeder=%v err=%v", feeder, err)
	}
	if feeder, err := NewDBSeriesFeeder(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("missing historical strategy state returned feeder=%v err=%v", feeder, err)
	}
}

func TestExplicitSeriesFeedersRejectForeignRuntimeIdentityBeforeIO(t *testing.T) {
	deps := &data.RuntimeDeps{
		Env: &rtenv.Env{},

		Strategies:   strat.NewState(),
		Exchange:     exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owner", MarketType: banexg.MarketSpot}}),
		ExchangeName: "owner",
		MarketType:   banexg.MarketSpot,
	}
	exs := &orm.Instrument{Scope: "foreign", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if feeder, err := data.NewSeriesFeeder(deps, exs, nil, false); err == nil || feeder != nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("series feeder = %#v, error = %v, want identity mismatch", feeder, err)
	}
	if feeder, err := NewDBSeriesFeeder(deps, exs, nil, false); err == nil || feeder != nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("DB feeder = %#v, error = %v, want identity mismatch", feeder, err)
	}
}
