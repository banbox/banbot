package entry

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestAlertOnlyForwardsMarkedErrors(t *testing.T) {
	core, seen := observer.New(zapcore.ErrorLevel)
	logger := zap.New(alertOnly{core})
	logger.Error("a websocket hiccup")
	logger.Warn("marked but not an error", zap.Bool(account.AlertKey, true))
	logger.With(zap.String("account", "a")).Error("the exit order was cancelled", zap.Bool(account.AlertKey, true))
	if all := seen.All(); len(all) != 1 || all[0].Message != "the exit order was cancelled" {
		t.Fatalf("forwarded %+v", all)
	}
}

func TestWatchRiskFreezeNotifiesEachFreezeOnce(t *testing.T) {
	states := []*account.RiskFreeze{{SinceMS: 1}, {SinceMS: 1}, nil, {SinceMS: 2}, {SinceMS: 2}}
	var at int
	var posted []int64
	ctx, cancel := context.WithCancel(context.Background())
	watchRiskFreeze(ctx, time.Millisecond, func(context.Context) *account.RiskFreeze {
		if at == len(states) {
			cancel()
			return nil
		}
		at++
		return states[at-1]
	}, func(freeze account.RiskFreeze) { posted = append(posted, freeze.SinceMS) })
	if len(posted) != 2 || posted[0] != 1 || posted[1] != 2 {
		t.Fatalf("posted %v", posted)
	}
}

func TestUnreportedExitsOnlyOnceAndNotOlderThanTheBacklog(t *testing.T) {
	seen := map[string]bool{}
	alerts := []account.ExitAlert{{AtMS: 5, OrderID: "old"}, {AtMS: 20, OrderID: "a"}}
	if got := unreportedExits(alerts, 10, seen); len(got) != 1 || got[0].OrderID != "a" {
		t.Fatalf("got %+v", got)
	}
	alerts = append(alerts, account.ExitAlert{AtMS: 30, OrderID: "a"}) // cancelled again later
	if got := unreportedExits(alerts, 10, seen); len(got) != 1 || got[0].AtMS != 30 {
		t.Fatalf("got %+v", got)
	}
}
