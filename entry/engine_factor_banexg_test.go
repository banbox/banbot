package entry

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	faccount "github.com/banbox/banbot/factor/account"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type factorBindingExchange struct {
	banexg.Venue
	market *banexg.Market
	base   *banexg.Exchange
}

func (e *factorBindingExchange) GetMarket(string) (*banexg.Market, *errs.Error) { return e.market, nil }
func (e *factorBindingExchange) GetExg() *banexg.Exchange                       { return e.base }
func (e *factorBindingExchange) Info() *banexg.ExgInfo                          { return e.base.ExgInfo }
func (e *factorBindingExchange) FetchFundingCash(context.Context, string, string, int64, int64) ([]banexg.FundingCash, *errs.Error) {
	return nil, nil
}

func TestDefaultFactorLiveBindingRejectsIncorrectEconomicUnitsAndRetainsFields(t *testing.T) {
	market := &banexg.Market{ID: "asset", Symbol: "asset/USD:USD", Contract: true, Linear: true, Swap: true, Settle: "USD", ContractSize: 1, Precision: &banexg.Precision{Amount: .1, ModeAmount: banexg.PrecModeTickSize, Price: 1, ModePrice: banexg.PrecModeTickSize}, Limits: banexg.MarketLimits{Amount: banexg.LimitRange{Min: .1}, Cost: banexg.LimitRange{Min: 5}}}
	exchange := &factorBindingExchange{market: market, base: &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "venue"}, MarketStore: banexg.MarketStore{CurrenciesByCode: banexg.CurrencyMap{"USD": {Code: "USD", Precision: 3, PrecMode: banexg.PrecModeDecimalPlace}}}}}
	unit, err := venue.InstrumentFromBanexgMarket("asset", market, exchange.base.CurrenciesByCode["USD"], banexgRules("test", market))
	if err != nil {
		t.Fatal(err)
	}
	c := runner.Config{
		AccountConfig: runner.AccountConfig{
			AccountID: "account",
			Execution: faccount.ExecutionConfig{Instruments: map[int32]ledger.Instrument{1: unit}},
		},
		InputConfig: runner.InputConfig{
			FundingSource: "funding",
			Snapshot:      fcore.SnapshotSpec{SIDMap: map[int32]string{1: market.Symbol}, SourceVersions: map[string]string{"kline": "v1", "funding": "v1"}},
		},
	}
	c.Manifest.Currency, c.Manifest.Costs.FundingPolicy = "USD", "required-stream"
	snapshot := config.NewSpec(&config.Config{Env: "prod", Markets: config.SingleMarket("crypto", "venue", "linear")})
	factory, err := factorLiveFactory("")
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"multiplier", "step", "tick", "minimum"} {
		bad := unit
		switch kind {
		case "multiplier":
			bad.ContractSize = dnum.RequireFromString("0.1")
		case "step":
			bad.QuantityStep = dnum.RequireFromString("0.01")
		case "tick":
			bad.PriceTick = dnum.RequireFromString("0.1")
		case "minimum":
			bad.MinNotional = dnum.Zero
		}
		c.Execution.Instruments[1] = bad
		if _, err := factory(context.Background(), exchange, snapshot, c); err == nil {
			t.Fatal("unsafe economic unit accepted", kind)
		}
	}
	c.Execution.Instruments[1] = unit
	binding, err := factory(context.Background(), exchange, snapshot, c)
	if err != nil || len(binding.Sources) != 1 || !binding.BootstrapCapital {
		t.Fatal(binding, err)
	}
	values := map[string]any{"close": 100.0, "nullable": nil, "integer": int64(7), "text": "extra"}
	row, err := binding.Record(&orm.DataSeries{Source: "kline", Sid: 1, TimeMS: 100, EndMS: 200, TimeFrame: "1m", Closed: true, Values: values}, 201)
	if err != nil || row.EventTime != 200 || row.AvailableAt != 201 || row.Series.Values["integer"] != int64(7) || row.Series.Values["nullable"] != nil {
		t.Fatal("live mapper lost fields or visibility", row, err)
	}
	values["text"] = "changed"
	if row.Series.Values["text"] != "extra" {
		t.Fatal("live mapper retained mutable caller map")
	}
	snapshot = config.NewSpec(&config.Config{Env: "dry_run", Markets: config.SingleMarket("crypto", "venue", "linear")})
	if _, err := factory(context.Background(), exchange, snapshot, c); err == nil {
		t.Fatal("dry_run admitted by the real-account binding")
	}
	snapshot = config.NewSpec(&config.Config{Env: "test", Markets: config.SingleMarket("crypto", "venue", "linear")})
	binding, err = factory(context.Background(), exchange, snapshot, c)
	if err != nil || binding.Account.VenueSessionIdentity != "venue/test" {
		t.Fatalf("the test environment binds its own account identity: %+v %v", binding.Account, err)
	}
}

func (e *factorBindingExchange) AllMarkets() banexg.MarketMap { return e.GetExg().AllMarkets() }

func (e *factorBindingExchange) CurrencyByCode(code string) *banexg.Currency {
	return e.GetExg().CurrencyByCode(code)
}
