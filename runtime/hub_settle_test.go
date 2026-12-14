package runtime

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

// oldHub is a client of a Hub that does not serve the settle-event messages.
type oldHub struct{ *hub.HubClient }

func (oldHub) ApplySettleEvent(context.Context, ledger.AccountKey, string, ledger.BookEvent) (account.SettleOutcome, error) {
	return account.SettleOutcome{}, hub.ErrSettleUnsupported
}
func (oldHub) SettleState(context.Context, ledger.AccountKey) (store.SettleState, error) {
	return store.SettleState{}, hub.ErrSettleUnsupported
}
func (oldHub) SettleStatus(context.Context, ledger.AccountKey) (account.SettleStatus, error) {
	return account.SettleStatus{}, hub.ErrSettleUnsupported
}

func settleRuleInstrument(t *testing.T) ledger.Instrument {
	t.Helper()
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	spec := rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "USDT", Settle: "USDT"}
	rules, err := resolver.Resolve("cn_stock", &spec)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "sh", Rules: rules, MoneyScale: 2, Calendar: calendar.FullDayID})
	if err != nil {
		t.Fatal(err)
	}
	return inst
}

// A remote Hub account with a rule-bound instrument checks the Hub's settle protocol at start: a Hub that serves
// it passes (and the manager's host is joined at CleanUp), a Hub that does not is a typed start error.
func TestHubRemoteSettleTransportIsCheckedAtStart(t *testing.T) {
	f := newHubTSFixture(t, nil)
	if f.bridge.Bridge.Instruments == nil {
		t.Skip("fixture has no instrument map")
	}
	f.bridge.Bridge.Instruments["600000"] = settleRuleInstrument(t)
	if err := f.manager.BindJobs(nil); err != nil {
		t.Fatalf("a Hub that serves settle events refused the start: %v", err)
	}
	if health := f.manager.SettleHealth(); health.Degraded {
		t.Fatalf("health = %+v", health)
	}

	if e := f.manager.CleanUp(); e != nil {
		t.Fatal(e)
	}
	cfg := *f.bridge
	cfg.Client = oldHub{f.client}
	restarted, err := orders.NewTSOrderMgr(f.rt.BizDeps(), &cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.CleanUp()
	if err := restarted.BindJobs(nil); !errors.Is(err, hub.ErrSettleUnsupported) {
		t.Fatalf("start on a Hub without settle events: %v", err)
	}
}
