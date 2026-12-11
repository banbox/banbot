package orm

import (
	"context"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// A download extends the adjustment line of an instrument whose venue has the capability, at most once per
// adjSyncEveryMS; a failed attempt is retried by the next download; other venues are never asked.
func TestDownloadSyncsAdjustmentsByCapability(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.days(10, 10, 5, 5.1)
		key := adjSyncKey{storage: env.q.Storage(), sid: env.ins.ID}
		t.Cleanup(func() { adjSyncSeen.Delete(key) })
		adjSyncSeen.Delete(key)

		syncAdjustmentsAfterDownload(ctx, env.q, &adjBareVenue{}, env.ins, 12*adjTestDay)
		if _, seen := adjSyncSeen.Load(key); seen {
			t.Fatalf("a venue without the capability must not be tracked")
		}

		venue := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, err: errs.NewMsg(errs.CodeNetFail, "down")}
		syncAdjustmentsAfterDownload(ctx, env.q, venue, env.ins, 12*adjTestDay)
		if _, seen := adjSyncSeen.Load(key); seen || venue.actionCalls != 1 {
			t.Fatalf("a failed sync must be retried: seen=%v calls=%d", seen, venue.actionCalls)
		}
		if got := getFactors(t, env.q, env.ins.ID); len(got) != 0 {
			t.Fatalf("a failed sync stored factors: %+v", got)
		}

		venue.err = nil
		venue.actions = []*banexg.CorpAction{{Type: banexg.CorpSplit, ExTime: 11 * adjTestDay, Ratio: 2}}
		syncAdjustmentsAfterDownload(ctx, env.q, venue, env.ins, 12*adjTestDay)
		got := getFactors(t, env.q, env.ins.ID)
		if len(got) != 1 || got[0].StartMs != 11*adjTestDay || got[0].Factor != 2 || got[0].Share != 2 {
			t.Fatalf("factors after the download: %+v", got)
		}
		calls := venue.actionCalls
		// the next bars arrive a minute later: no request
		syncAdjustmentsAfterDownload(ctx, env.q, venue, env.ins, 12*adjTestDay+60_000)
		if venue.actionCalls != calls {
			t.Fatalf("sync repeated inside the interval")
		}
		syncAdjustmentsAfterDownload(ctx, env.q, venue, env.ins, 12*adjTestDay+adjSyncEveryMS)
		if venue.actionCalls != calls+1 {
			t.Fatalf("sync not repeated after the interval")
		}
		// a continuous series has a roll table, not corporate actions
		combined := *env.ins
		combined.Combined = true
		syncAdjustmentsAfterDownload(ctx, env.q, venue, &combined, 20*adjTestDay)
		if venue.actionCalls != calls+1 {
			t.Fatalf("a continuous series must not be synced from corporate actions")
		}
	})
}
