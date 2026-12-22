package entry

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	storepkg "github.com/banbox/banbot/execution/store"
	venuepkg "github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type contractUnitsExchange struct{ banexg.Venue }

func (contractUnitsExchange) LoadMarkets(bool, map[string]any) (banexg.MarketMap, *errs.Error) {
	return nil, nil
}

func (contractUnitsExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	return &banexg.Market{ID: "BTC-USDT-SWAP", Symbol: symbol, Base: "BTC", Quote: "USDT", Settle: "USDT", Contract: true, Linear: true, Swap: true, Active: true, ContractSize: 0.01,
		Precision: &banexg.Precision{Amount: 0.0001, ModeAmount: banexg.PrecModeTickSize, Price: 0.1, ModePrice: banexg.PrecModeTickSize}}, nil
}

func (contractUnitsExchange) CurrencyByCode(code string) *banexg.Currency {
	return &banexg.Currency{ID: code, Code: code, Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}
}

// A Hub registration written with the venue contract size (its host declaration file, or a robot not upgraded with
// the Hub) is refused as an old-unit store, not as an unexplained metadata disagreement.
func TestHubRefusesRegistrationOfOldContractUnits(t *testing.T) {
	exchange := contractUnitsExchange{}
	market, _ := exchange.GetMarket("BTC/USDT:USDT")
	expected, err := venuepkg.InstrumentFromBanexgMarket("BTC", market, settleCurrency(exchange, market), profileRules("okx", "", "", nil))
	if err != nil {
		t.Fatal(err)
	}
	old := expected
	old.ContractSize, old.Version = dnum.RequireFromString("0.01"), "rule-old"
	c := HubAccountConfig{Exchange: "okx", Instruments: []venuepkg.BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: old}}}
	_, err = verifyHubInstruments(context.Background(), exchange, hub.HubAccountRegistration{Env: core.RunEnvDryRun}, &c)
	if !errors.Is(err, storepkg.ErrContractSizeUnits) {
		t.Fatal(err)
	}
	c.Instruments[0].Instrument = expected
	if _, err = verifyHubInstruments(context.Background(), exchange, hub.HubAccountRegistration{Env: core.RunEnvDryRun}, &c); errors.Is(err, storepkg.ErrContractSizeUnits) {
		t.Fatal(err)
	}
}
