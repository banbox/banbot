package entry

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type accountCheckFake struct {
	banexg.Venue
	access    *banexg.AccountAccess
	accessErr *errs.Error
	calls     int
}

func (f *accountCheckFake) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	f.calls++
	return &banexg.Balances{}, nil
}

func (f *accountCheckFake) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	f.calls++
	return f.access, f.accessErr
}

func accountCheckRequest(env string) hub.HubAccountRegistration {
	return hub.HubAccountRegistration{
		Env:     env,
		Account: ledger.AccountKey{VenueSessionIdentity: "binance/linear/" + env, Account: "acc", SettlementDomain: "USDT"},
	}
}

func accountCheckCredential() *config.AccountConfig {
	return &config.AccountConfig{Venue: "binance", Prod: &config.ApiSecretConfig{APIKey: "KEY-MATERIAL-1", APISecret: "SECRET-MATERIAL-2"}}
}

func TestVerifyHubProductionAccountNoTradePermission(t *testing.T) {
	f := &accountCheckFake{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: false, PosMode: banexg.PosModeOneWay}}
	err := verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", "")
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "trad") {
		t.Fatalf("want trade permission error, got %v", err)
	}
	if strings.Contains(err.Error(), "KEY-MATERIAL") || strings.Contains(err.Error(), "SECRET-MATERIAL") {
		t.Fatalf("error leaks credentials: %v", err)
	}
}

func TestVerifyHubProductionAccountRedactsCredentialsFromVenueErrors(t *testing.T) {
	f := &accountCheckFake{access: &banexg.AccountAccess{}, accessErr: errs.NewMsg(core.ErrRunTime, "bad key KEY-MATERIAL-1 rejected")}
	err := verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", "")
	if err == nil {
		t.Fatal("expected access fetch failure to fail registration")
	}
	if strings.Contains(err.Error(), "KEY-MATERIAL") {
		t.Fatalf("error leaks credentials: %v", err)
	}
}

// A hedge account fails the oneway policy (the default) with the typed issue, whatever the venue.
func TestVerifyHubProductionAccountRejectsHedgeMode(t *testing.T) {
	f := &accountCheckFake{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true, PosMode: banexg.PosModeHedge}}
	err := verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", "")
	if err == nil || !strings.Contains(err.Error(), "hedge") || !strings.Contains(err.Error(), "position_mode_unsupported") {
		t.Fatalf("want the typed hedge issue, got %v", err)
	}
}

func TestVerifyHubProductionAccountWarningsOnlySucceeds(t *testing.T) {
	f := &accountCheckFake{access: &banexg.AccountAccess{
		TradeKnown: true, TradeAllowed: true,
		WithdrawKnown: true, WithdrawAllowed: true,
		IPKnown: true, IPAny: true,
		PosMode: banexg.PosModeOneWay,
	}}
	if err := verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", ""); err != nil {
		t.Fatalf("warnings must not fail registration: %v", err)
	}
}

func TestVerifyHubProductionAccountUnknownCapabilityMatchesLegacy(t *testing.T) {
	f := &accountCheckFake{access: &banexg.AccountAccess{}}
	if err := verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", ""); err != nil {
		t.Fatalf("unknown capability must not block: %v", err)
	}
	f = &accountCheckFake{access: nil}
	if err := verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", ""); err != nil {
		t.Fatalf("nil access must not block: %v", err)
	}
}

func TestVerifyHubProductionAccountSkipsDryRun(t *testing.T) {
	f := &accountCheckFake{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: false, PosMode: banexg.PosModeHedge}}
	if err := verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvDryRun), nil, "binance", ""); err != nil {
		t.Fatalf("dry-run must not be checked: %v", err)
	}
	if f.calls != 0 {
		t.Fatalf("dry-run performed %d exchange calls", f.calls)
	}
}

type hedgeCapableFake struct{ accountCheckFake }

func (f *hedgeCapableFake) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
}
func (f *hedgeCapableFake) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: f.Info(), PositionModes: banexg.PositionModeCaps{Hedge: true}}
}

// The Hub registration applies the same position policy as an embedded start: a hedge account passes under hedge or
// auto, fails under oneway with the typed issue, and a one-way account fails under hedge.
func TestVerifyHubProductionAccountAppliesThePositionPolicy(t *testing.T) {
	run := func(reported, policy string) error {
		f := &hedgeCapableFake{accountCheckFake{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true, PosMode: reported}}}
		return verifyHubProductionAccount(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", policy)
	}
	for _, c := range []struct {
		reported, policy string
		want             string
	}{
		{banexg.PosModeHedge, "", "position_mode_mismatch"},
		{banexg.PosModeHedge, "oneway", "position_mode_mismatch"},
		{banexg.PosModeHedge, "hedge", ""},
		{banexg.PosModeHedge, "auto", ""},
		{banexg.PosModeOneWay, "", ""},
		{banexg.PosModeOneWay, "hedge", "position_mode_mismatch"},
		{banexg.PosModeOneWay, "auto", ""},
	} {
		err := run(c.reported, c.policy)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Fatalf("reported %s policy %q: want %q, got %v", c.reported, c.policy, c.want, err)
		}
	}
}

func mustDec(t *testing.T, text string) dnum.Dec {
	t.Helper()
	d, err := dnum.NewFromString(text)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

type balanceCheckFake struct {
	accountCheckFake
	total float64
}

func (f *balanceCheckFake) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{Assets: map[string]*banexg.Asset{"USDT": {Code: "USDT", Free: f.total, Total: f.total}}}, nil
}

// A Hub registration holds the account to the capital the robot declares for it, in the account's settlement
// currency: a third of it, the same floor the embedded start and `tool check-account` apply.
func TestVerifyHubProductionAccountHoldsTheDeclaredCapital(t *testing.T) {
	access := &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true, PosMode: banexg.PosModeOneWay}
	check := func(total float64, capital string) error {
		f := &balanceCheckFake{accountCheckFake: accountCheckFake{access: access}, total: total}
		return verifyHubProductionAccountFor(f, accountCheckRequest(core.RunEnvProd), accountCheckCredential(), "binance", "", mustDec(t, capital))
	}
	if err := check(800, "2700"); err == nil || !strings.Contains(err.Error(), "Balance below 1/3 of wallet_amounts: USDT 800") {
		t.Fatalf("a balance under a third of the capital must refuse the registration: %v", err)
	}
	if err := check(1000, "2700"); err != nil {
		t.Fatalf("a balance above the floor registers: %v", err)
	}
	if err := check(1, "0"); err != nil {
		t.Fatalf("without a declared capital nothing is compared: %v", err)
	}
}
