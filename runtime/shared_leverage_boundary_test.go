package runtime

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// The leverage rule is a committer capability: a live owner trades one account leverage and refuses another one
// before anything is allocated (a leverage equal to the account's is no change and is accepted); a replay allows a
// per-order leverage (LeverageChange).
func TestSharedLiveRejectsStrategyLeverageBeforeAllocation(t *testing.T) {
	f := newHubTSFixture(t, nil)
	before, err := f.client.Snapshot(context.Background(), f.owner.key)
	if err != nil {
		t.Fatal(err)
	}
	fills := f.owner.adapter.Metrics().Fills
	od, e := f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "lev5", Tag: "leverage", Amount: 1, Leverage: 5})
	if e == nil || od != nil {
		t.Fatal("strategy leverage 5 bypassed unsupported live leverage policy", od, e)
	}
	after, err := f.client.Snapshot(context.Background(), f.owner.key)
	if err != nil || !reflect.DeepEqual(before, after) || f.owner.adapter.Metrics().Fills != fills {
		t.Fatal("rejected leverage changed ledger or submitted a venue order", err)
	}
	od, e = f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "lev1", Tag: "same", Amount: 1, Leverage: 1})
	if e != nil || od == nil {
		t.Fatal("the account's own leverage is no change", od, e)
	}
}

func TestSharedReplayAllowsPerOrderLeverage(t *testing.T) {
	f := newSharedTriggerFixture(t)
	od := f.entry(t, &strat.EnterReq{Tag: "leverage", Amount: 1, Leverage: 5})
	if od == nil || od.Leverage != 5 {
		t.Fatal("replay refused or lost a per-order leverage", od)
	}
}
