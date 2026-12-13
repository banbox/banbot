package archive

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// An archive carries the factor line with its share factors and the corporate actions; importing it into
// another database maps the sids, appends to what is stored there and replaces nothing.
func TestTransferCarriesFactorSharesAndCorpActions(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		ctx := context.Background()
		src := adjusttest.NewAdjTestEnv(t, quest, 5)
		stock := src.Instrument(t, 7, "600000")
		src.Instrument(t, 8, "600001") // nothing stored for it
		points := ormtest.AdjScenarios()[3].Points
		if _, err := adjust.On(src.Q).AppendAdjFactors(ctx, stock.ID, points); err != nil {
			t.Fatal(err)
		}
		actions := []*orm.CorpAction{
			{Sid: 7, ExMS: 11 * ormtest.AdjTestDay, Type: orm.CorpDividend, Cash: 0.5, Currency: "CNY", PayMS: 12 * ormtest.AdjTestDay},
			{Sid: 7, ExMS: 13 * ormtest.AdjTestDay, Type: orm.CorpSplit, Ratio: 2},
			{Sid: 7, ExMS: 15 * ormtest.AdjTestDay, Type: orm.CorpRights, Ratio: 0.3, Cash: 8},
			{Sid: 7, ExMS: 16 * ormtest.AdjTestDay, Type: orm.CorpDividend, Cash: 0.1},
		}
		if _, err := adjust.On(src.Q).SaveCorpActions(ctx, actions); err != nil {
			t.Fatal(err)
		}
		if _, err := adjust.On(src.Q).DelCorpActions(ctx, 7, actions[3].Key()); err != nil { // a removed action is not exported
			t.Fatal(err)
		}
		opts := storage.KlineRuntimeOptions{NowMS: ormtest.AdjTestNow, ClockValid: true, Live: true, Storage: src.Storage}
		deps := KDataTransferDeps{Context: ctx, Storage: src.Storage, Symbols: src.Catalog, KlineOptions: &opts}
		item := &config.MarketSymbolsRange{MarketRange: &config.MarketRange{Venue: "test", Market: stock.Kind, TimeRange: "19700101-19700201"}}
		facs, acts, err := genExpAdjFactors(deps, []*config.MarketSymbolsRange{item})
		if err != nil {
			t.Fatal(err)
		}
		if len(facs) != 3 || len(acts) != 3 {
			t.Fatalf("exported %d factors and %d actions", len(facs), len(acts))
		}
		for i, f := range facs {
			if f.Sid != 7 || f.SubId != 0 || f.StartMs != points[i].StartMS || !ormtest.AdjNear(f.Factor, points[i].Factor) || !ormtest.AdjNear(f.Share, points[i].Share) {
				t.Fatalf("exported factor %d = %+v, want %+v", i, f, points[i])
			}
		}
		// a time range limits both
		item.TimeRange = "19700113-19700115" // days 12..14
		if f2, a2, err := genExpAdjFactors(deps, []*config.MarketSymbolsRange{item}); err != nil || len(f2) != 1 || len(a2) != 1 ||
			f2[0].StartMs != 13*ormtest.AdjTestDay || a2[0].Type != orm.CorpSplit {
			t.Fatalf("ranged export: %+v %+v err=%v", f2, a2, err)
		}

		// The target stores the instrument as sid 70 and already holds the first point and a corrected dividend.
		dst := adjusttest.NewAdjTestEnv(t, quest, 5)
		dst.Instrument(t, 70, "600000")
		if _, err := adjust.On(dst.Q).AppendAdjFactors(ctx, 70, points[:1]); err != nil {
			t.Fatal(err)
		}
		if _, err := adjust.On(dst.Q).SaveCorpActions(ctx, []*orm.CorpAction{{Sid: 70, ExMS: 11 * ormtest.AdjTestDay, Type: orm.CorpDividend, Cash: 0.55}}); err != nil {
			t.Fatal(err)
		}
		dstOpts := opts
		dstOpts.Storage = dst.Storage
		dstDeps := KDataTransferDeps{Context: ctx, Storage: dst.Storage, Symbols: dst.Catalog, KlineOptions: &dstOpts}
		idMap := map[int32]int32{7: 70}
		for round := 0; round < 2; round++ { // importing twice changes nothing
			if err := importAdjFactorsWithDeps(dstDeps, idMap, facs); err != nil {
				t.Fatal(err)
			}
			if err := importCorpActionsWithDeps(dstDeps, idMap, acts); err != nil {
				t.Fatal(err)
			}
			if got := adjusttest.StoredPoints(t, dst.Q, 70); !ormtest.AdjPointsNear(got, points) {
				t.Fatalf("round %d: imported line = %+v", round, got)
			}
			got := adjusttest.ListActions(t, dst.Q, 70, 0, 0)
			if len(got) != 3 || got[0].Cash != 0.55 || got[1].Type != orm.CorpSplit || got[1].Ratio != 2 || got[2].Type != orm.CorpRights || got[2].Cash != 8 {
				t.Fatalf("round %d: imported actions = %+v", round, got)
			}
		}
		if line := adjusttest.FactorLine(t, dst.Q, 70); line == nil || len(line.Points) != 3 {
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
