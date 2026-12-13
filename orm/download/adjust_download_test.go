package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// A download extends the adjustment line of an instrument whose venue has the capability, at most once per
// adjSyncEveryMS; a failed attempt is retried by the next download; other venues are never asked.
func TestDownloadSyncsAdjustmentsByCapability(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.Days(10, 10, 5, 5.1)
		seen := &storage.Attached[adjSeen](env.Q.Storage()).LastSeen
		seen.Forget(env.Ins.ID)
		isSeen := func() bool { _, ok := seen.Last(env.Ins.ID); return ok }

		syncAdjustmentsAfterDownload(ctx, env.Q, &ormtest.AdjBareVenue{}, env.Ins, 12*ormtest.AdjTestDay)
		if isSeen() {
			t.Fatalf("a venue without the capability must not be tracked")
		}

		venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Err: errs.NewMsg(errs.CodeNetFail, "down")}
		syncAdjustmentsAfterDownload(ctx, env.Q, venue, env.Ins, 12*ormtest.AdjTestDay)
		if isSeen() || venue.ActionCalls != 1 {
			t.Fatalf("a failed sync must be retried: seen=%v calls=%d", isSeen(), venue.ActionCalls)
		}
		if got := adjusttest.GetFactors(t, env.Q, env.Ins.ID); len(got) != 0 {
			t.Fatalf("a failed sync stored factors: %+v", got)
		}

		venue.Err = nil
		venue.Actions = []*banexg.CorpAction{{Type: banexg.CorpSplit, ExTime: 11 * ormtest.AdjTestDay, Ratio: 2}}
		syncAdjustmentsAfterDownload(ctx, env.Q, venue, env.Ins, 12*ormtest.AdjTestDay)
		got := adjusttest.GetFactors(t, env.Q, env.Ins.ID)
		if len(got) != 1 || got[0].StartMs != 11*ormtest.AdjTestDay || got[0].Factor != 2 || got[0].Share != 2 {
			t.Fatalf("factors after the download: %+v", got)
		}
		calls := venue.ActionCalls
		// the next bars arrive a minute later: no request
		syncAdjustmentsAfterDownload(ctx, env.Q, venue, env.Ins, 12*ormtest.AdjTestDay+60_000)
		if venue.ActionCalls != calls {
			t.Fatalf("sync repeated inside the interval")
		}
		syncAdjustmentsAfterDownload(ctx, env.Q, venue, env.Ins, 12*ormtest.AdjTestDay+adjSyncEveryMS)
		if venue.ActionCalls != calls+1 {
			t.Fatalf("sync not repeated after the interval")
		}
		// a continuous series has a roll table, not corporate actions
		combined := *env.Ins
		combined.Combined = true
		syncAdjustmentsAfterDownload(ctx, env.Q, venue, &combined, 20*ormtest.AdjTestDay)
		if venue.ActionCalls != calls+1 {
			t.Fatalf("a continuous series must not be synced from corporate actions")
		}
	})
}
