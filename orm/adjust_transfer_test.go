package orm

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
)

// An archive carries the factor line with its share factors and the corporate actions; importing it into
// another database maps the sids, appends to what is stored there and replaces nothing.
func TestTransferCarriesFactorSharesAndCorpActions(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		ctx := context.Background()
		src := newAdjTestEnv(t, quest, 5)
		stock := src.instrument(t, 7, "600000")
		src.instrument(t, 8, "600001") // nothing stored for it
		points := adjScenarios()[3].points
		if _, err := src.q.AppendAdjFactors(ctx, stock.ID, points); err != nil {
			t.Fatal(err)
		}
		actions := []*CorpAction{
			{Sid: 7, ExMS: 11 * adjTestDay, Type: CorpDividend, Cash: 0.5, Currency: "CNY", PayMS: 12 * adjTestDay},
			{Sid: 7, ExMS: 13 * adjTestDay, Type: CorpSplit, Ratio: 2},
			{Sid: 7, ExMS: 15 * adjTestDay, Type: CorpRights, Ratio: 0.3, Cash: 8},
			{Sid: 7, ExMS: 16 * adjTestDay, Type: CorpDividend, Cash: 0.1},
		}
		if _, err := src.q.SaveCorpActions(ctx, actions); err != nil {
			t.Fatal(err)
		}
		if _, err := src.q.DelCorpActions(ctx, 7, actions[3].Key()); err != nil { // a removed action is not exported
			t.Fatal(err)
		}
		opts := KlineRuntimeOptions{NowMS: adjTestNow, ClockValid: true, Live: true, Storage: src.storage}
		deps := KDataTransferDeps{Context: ctx, Storage: src.storage, Symbols: src.catalog, KlineOptions: &opts}
		item := &config.MarketSymbolsRange{MarketRange: &config.MarketRange{Venue: "test", Market: stock.Kind, TimeRange: "19700101-19700201"}}
		facs, acts, err := genExpAdjFactors(deps, []*config.MarketSymbolsRange{item})
		if err != nil {
			t.Fatal(err)
		}
		if len(facs) != 3 || len(acts) != 3 {
			t.Fatalf("exported %d factors and %d actions", len(facs), len(acts))
		}
		for i, f := range facs {
			if f.Sid != 7 || f.SubId != 0 || f.StartMs != points[i].StartMS || !adjNear(f.Factor, points[i].Factor) || !adjNear(f.Share, points[i].Share) {
				t.Fatalf("exported factor %d = %+v, want %+v", i, f, points[i])
			}
		}
		// a time range limits both
		item.TimeRange = "19700113-19700115" // days 12..14
		if f2, a2, err := genExpAdjFactors(deps, []*config.MarketSymbolsRange{item}); err != nil || len(f2) != 1 || len(a2) != 1 ||
			f2[0].StartMs != 13*adjTestDay || a2[0].Type != CorpSplit {
			t.Fatalf("ranged export: %+v %+v err=%v", f2, a2, err)
		}

		// The target stores the instrument as sid 70 and already holds the first point and a corrected dividend.
		dst := newAdjTestEnv(t, quest, 5)
		dst.instrument(t, 70, "600000")
		if _, err := dst.q.AppendAdjFactors(ctx, 70, points[:1]); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.q.SaveCorpActions(ctx, []*CorpAction{{Sid: 70, ExMS: 11 * adjTestDay, Type: CorpDividend, Cash: 0.55}}); err != nil {
			t.Fatal(err)
		}
		dstOpts := opts
		dstOpts.Storage = dst.storage
		dstDeps := KDataTransferDeps{Context: ctx, Storage: dst.storage, Symbols: dst.catalog, KlineOptions: &dstOpts}
		idMap := map[int32]int32{7: 70}
		for round := 0; round < 2; round++ { // importing twice changes nothing
			if err := importAdjFactorsWithDeps(dstDeps, idMap, facs); err != nil {
				t.Fatal(err)
			}
			if err := importCorpActionsWithDeps(dstDeps, idMap, acts); err != nil {
				t.Fatal(err)
			}
			if got := storedPoints(t, dst.q, 70); !adjPointsNear(got, points) {
				t.Fatalf("round %d: imported line = %+v", round, got)
			}
			got := listActions(t, dst.q, 70, 0, 0)
			if len(got) != 3 || got[0].Cash != 0.55 || got[1].Type != CorpSplit || got[1].Ratio != 2 || got[2].Type != CorpRights || got[2].Cash != 8 {
				t.Fatalf("round %d: imported actions = %+v", round, got)
			}
		}
		if line := factorLine(t, dst.q, 70); line == nil || len(line.Points) != 3 {
			t.Fatalf("the importing runtime does not see the line: %+v", line)
		}
		// an archive naming a sid the import did not map is refused
		if err := importAdjFactorsWithDeps(dstDeps, map[int32]int32{}, facs); err == nil {
			t.Fatal("factors of an unmapped sid were imported")
		}
		if err := importCorpActionsWithDeps(dstDeps, map[int32]int32{}, acts); err == nil {
			t.Fatal("actions of an unmapped sid were imported")
		}
	})
}
