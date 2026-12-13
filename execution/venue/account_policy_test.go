package venue

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


func TestAccountPolicyCannotBeOverwrittenByStrategyCheckpoint(t *testing.T) {
	s, _, _, _ := testStore(t)
	p := store.AccountPolicy{Version: "v1", Currency: s.Account().SettlementDomain, MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(1000), MaxVirtualGross: dnum.NewFromInt(1000), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"a": dnum.NewFromInt(1000)}}
	if err := s.RegisterAccountPolicy(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(p)
	if err := s.SaveStrategyCheckpoint(context.Background(), "account-risk", "policy-v1", body); err == nil {
		t.Fatal("generic checkpoint bypassed immutable policy registration")
	}
	p.StrategyGrossLimits["a"] = dnum.NewFromInt(2000)
	if err := s.RegisterAccountPolicy(context.Background(), p); err == nil {
		t.Fatal("registered cap changed")
	}
	old, err := s.AccountPolicy(context.Background())
	if err != nil || !old.StrategyGrossLimits["a"].Equal(dnum.NewFromInt(1000)) {
		t.Fatal("failed mutation changed durable policy", old, err)
	}
}
