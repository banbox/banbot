package entry

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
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
	_, err = verifyHubInstruments(context.Background(), exchange, hub.HubAccountRegistration{Env: core.RunEnvDryRun}, &c, storepkg.MoneyScales{})
	if !errors.Is(err, storepkg.ErrContractSizeUnits) {
		t.Fatal(err)
	}
	c.Instruments[0].Instrument = expected
	if _, err = verifyHubInstruments(context.Background(), exchange, hub.HubAccountRegistration{Env: core.RunEnvDryRun}, &c, storepkg.MoneyScales{}); errors.Is(err, storepkg.ErrContractSizeUnits) {
		t.Fatal(err)
	}
}

// A hand-written old contract_size on an account without such data asks for a configuration change, not for the
// removal of a store.
func TestHubContractUnitsAdvice(t *testing.T) {
	old := &oldContractUnitsError{instrument: "BTC", declared: dnum.RequireFromString("0.01")}
	fresh := explainContractUnits(old, hubPlan{}, "/data/execution/x")
	if strings.Contains(fresh.Error(), "remove the store") || !strings.Contains(fresh.Error(), "contract_size to 1") {
		t.Fatal(fresh)
	}
	file := hubHostDeclaration{Instruments: []venuepkg.BanexgInstrument{{Instrument: ledger.Instrument{ID: "BTC", ContractSize: dnum.RequireFromString("0.01")}}}}
	stored := explainContractUnits(old, hubPlan{File: &file}, "/data/execution/x")
	if !errors.Is(stored, storepkg.ErrContractSizeUnits) || !strings.Contains(stored.Error(), "/data/execution/x") {
		t.Fatal(stored)
	}
}
