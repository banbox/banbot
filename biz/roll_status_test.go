package biz

import (
	"github.com/banbox/banbot/rtenv"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// Only a leg that ended failed is listed for the dashboard; a leg still retrying is not, and a manager without
// a roll state machine lists nothing.
func TestRollFailuresListFailedLegsOnly(t *testing.T) {
	r := newRollRig(t, 1, "")
	x := &scriptExec{script: []rollTry{{Kind: tryDeferred, Reason: "not_tradable"}}}
	b := r.book(x)
	b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
	b.step(r.bar(0))
	if got := failuresOf(b); len(got) != 0 {
		t.Fatalf("a leg that is still retrying is not a failure: %+v", got)
	}
	for i := 1; i <= 3; i++ {
		b.step(r.bar(i))
	}
	got := failuresOf(b)
	if len(got) != 1 || got[0].OrderID != r.od.ID || got[0].From != r.leg().FromSymbol || got[0].Reason == "" || got[0].Qty <= 0 {
		t.Fatalf("failures = %+v (leg %+v)", got, r.leg())
	}
	if failuresOf(nil) != nil || RollFailures(&RuntimeDeps{
		Env: &rtenv.Env{},
	}, "acc") != nil {
		t.Fatal("no roll book means no failures")
	}
}
