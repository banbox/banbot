package execution

import (
	"context"
	"encoding/json"
	"github.com/banbox/banbot/execution/dnum"
	"testing"
)

func TestAccountPolicyCannotBeOverwrittenByStrategyCheckpoint(t *testing.T) {
	s, _, _, _ := testStore(t)
	p := AccountPolicy{Version: "v1", Currency: s.Account().SettlementDomain, MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(1000), MaxVirtualGross: dnum.NewFromInt(1000), StrategyGrossLimits: map[StrategyID]dnum.Dec{"a": dnum.NewFromInt(1000)}}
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
