package entry

import (
	"github.com/banbox/banbot/rtenv"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// skipAccountVerify is the session.verifyAccounts substitute of tests whose
// exchange fakes have no account-access endpoint; they exercise ledger and
// quote wiring, not the account check, which is covered by this file and by the
// live package tests.
func skipAccountVerify(*biz.RuntimeDeps) error { return nil }

type deniedAccessExchange struct{ banexg.BanExchange }

func (deniedAccessExchange) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{}, nil
}

func (deniedAccessExchange) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	return &banexg.AccountAccess{TradeKnown: true, TradeAllowed: false}, nil
}

func TestProductionVerifierFailsClosedAndIsLiveVerifier(t *testing.T) {
	cfg := &config.AccountConfig{}
	err := (&explicitEntrySession{}).verifyEmbeddedAccounts(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd), core.WithMode(core.ModeLive)), Markets: fakeAccountMarkets(deniedAccessExchange{}, "", "acc"), Config: config.NewSnapshot(&config.Config{})},

		Accounts: map[string]*config.AccountConfig{"acc": cfg},
	})
	if err == nil || !strings.Contains(err.Error(), "acc") {
		t.Fatalf("a failed account check must be a startup error, got %v", err)
	}
	if cfg.NoTrade {
		t.Fatal("the embedded verifier must not rely on NoTrade")
	}
}
