package orders

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/strat"
)

func TestHubLadderRatesMatchSharedCutFraction(t *testing.T) {
	l, err := NewTPLadder(&strat.EnterReq{TakeProfits: []strat.TakeProfitTarget{{Price: 110, ExitRate: 0.3}, {Price: 105, ExitRate: 0.3}, {Price: 120, ExitRate: 0.4}}}, 100)
	if err != nil || l.Rungs[0].Price != 105 || l.Rungs[2].Price != 120 {
		t.Fatal(l, err)
	}
	want := []string{"0.3", "0.4285714285714286", "1"}
	for i, w := range want {
		got := l.TpSpec().Rate
		if got.Sub(dnum.RequireFromString(w)).Abs().GreaterThan(dnum.RequireFromString("0.000001")) || !l.TpSpec().Level.Equal(dnum.NewFromFloat(l.Rungs[i].Price)) {
			t.Fatalf("rung %d rate %s want %s", i, got, w)
		}
		l.Advance()
	}
	if l.TpSpec().Level.IsPositive() {
		t.Fatal("finished ladder must not install a take-profit")
	}
	if _, err = NewTPLadder(&strat.EnterReq{Short: true, TakeProfits: []strat.TakeProfitTarget{{Rate: 1.5}}}, 100); err == nil {
		t.Fatal("non-positive resolved rung must be refused")
	}
}

func TestTightenStopNeverLoosens(t *testing.T) {
	avg := dnum.NewFromInt(100)
	long := tightenStop(protectionStop(90, 0), dnum.Zero, avg, false)
	tight := tightenStop(protectionStop(102, 0), dnum.Zero, avg, false)
	short := tightenStop(protectionStop(110, 0), dnum.Zero, avg, true)
	shortTight := tightenStop(protectionStop(98, 0), dnum.Zero, avg, true)
	dist := tightenStop(protectionStop(0, 5), dnum.Zero, avg, false)
	for i, c := range []struct{ got, want int64 }{{long.Level.IntPart(), 100}, {tight.Level.IntPart(), 102}, {short.Level.IntPart(), 100}, {shortTight.Level.IntPart(), 98}, {dist.Level.IntPart(), 100}} {
		if c.got != c.want {
			t.Fatalf("case %d: %d != %d", i, c.got, c.want)
		}
	}
}

func TestHubJournalPlansAreAdditive(t *testing.T) {
	body, _ := json.Marshal(HubOrderJournal{})
	if strings.Contains(string(body), "Plans") || strings.Contains(string(body), "Followups") {
		t.Fatal("empty plans must not change the journal format")
	}
	var old HubOrderJournal
	if err := json.Unmarshal([]byte(`{"Version":"v","Lots":{}}`), &old); err != nil || old.Plans != nil {
		t.Fatal(err)
	}
}

func protectionStop(level, dist int64) execution.PositionProtection {
	return execution.PositionProtection{Kind: execution.StopLossProtection, Level: dnum.NewFromInt(level), Distance: dnum.NewFromInt(dist)}
}
