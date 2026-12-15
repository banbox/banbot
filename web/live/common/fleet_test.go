package common

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rtenv"
)

func TestFleetAccountsActiveTradable(t *testing.T) {
	root := &config.Config{Accounts: map[string]*config.AccountConfig{"b": {}, "a": {}, "view": {NoTrade: true}}}
	f := NewFleet(root)
	f.Add("b", &biz.RuntimeDeps{Env: &rtenv.Env{}})
	f.Add("a", &biz.RuntimeDeps{Env: &rtenv.Env{}})
	f.Add("a", &biz.RuntimeDeps{Env: &rtenv.Env{}}) // re-adding keeps one entry
	if got := f.Accounts(); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("accounts = %v", got)
	}
	if got := f.Tradable(); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("tradable = %v (the no_trade account is not tradable)", got)
	}
	if !f.Active("a") || !f.Active("view") || f.Active("zzz") {
		t.Fatal("an account is active when attached or configured")
	}
	f.Remove("a")
	if f.Deps("a") != nil || f.Deps("b") == nil || !f.Active("a") {
		t.Fatal("remove detaches the runtime; the configured account stays active")
	}
	if !f.First("key") || f.First("key") || !f.First("other") {
		t.Fatal("First fires once per key")
	}
	var nilFleet *Fleet
	if nilFleet.Root() != nil || nilFleet.Deps("a") != nil || len(nilFleet.Accounts()) != 0 || nilFleet.Active("a") || len(nilFleet.Tradable()) != 0 {
		t.Fatal("a nil fleet answers neutrally")
	}
}

func TestFleetMarketRefsUnionByLabel(t *testing.T) {
	newDeps := func(labels ...string) *biz.RuntimeDeps {
		state, err := core.NewState(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(state.Stop)
		refs := make([]core.MarketRef, 0, len(labels))
		for _, label := range labels {
			refs = append(refs, core.MarketRef{Label: label})
		}
		state.SetMarkets(refs)
		return &biz.RuntimeDeps{Env: &rtenv.Env{Core: state}}
	}
	f := NewFleet(nil)
	f.Add("a", newDeps("us", "crypto"))
	f.Add("b", newDeps("crypto", "cn"))
	refs := f.MarketRefs()
	var labels []string
	for _, ref := range refs {
		labels = append(labels, ref.Label)
	}
	if !slices.Equal(labels, []string{"cn", "crypto", "us"}) {
		t.Fatalf("labels = %v", labels)
	}
}
