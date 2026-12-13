package orders

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func le(id, qty int64, kind string, fee string) execution.LedgerEntry {
	return execution.LedgerEntry{ID: id, Kind: kind, Strategy: "s", Lot: "l", QuantityDelta: qty, Fee: dnum.RequireFromString(fee), AtMS: id * 1000}
}

type projCase struct {
	name    string
	short   bool
	entries []execution.LedgerEntry
	kinds   map[int64]execution.IntentKind // intent kind of each quantity-less fee correction
	entered int64
	exited  int64
	fees    string
	exitFee string
}

var projCases = []projCase{
	{name: "long entry only", entries: []execution.LedgerEntry{le(1, 10, "Fill", "0.5")}, entered: 10, fees: "0.5", exitFee: "0"},
	{name: "long partial then full exit", entries: []execution.LedgerEntry{le(1, 10, "Fill", "0.5"), le(2, -4, "Fill", "0.2"), le(3, -6, "Fill", "0.3")}, entered: 10, exited: 10, fees: "1", exitFee: "0.5"},
	{name: "short round trip", short: true, entries: []execution.LedgerEntry{le(1, -10, "Fill", "0.5"), le(2, 3, "Fill", "0.1"), le(3, 7, "Fill", "0.2")}, entered: 10, exited: 10, fees: "0.8", exitFee: "0.3"},
	{name: "scale in then exit", entries: []execution.LedgerEntry{le(1, 5, "Fill", "0.1"), le(2, 5, "Fill", "0.1"), le(3, -3, "Fill", "0.1")}, entered: 10, exited: 3, fees: "0.3", exitFee: "0.1"},
	{name: "exit fee correction", entries: []execution.LedgerEntry{le(1, 10, "Fill", "0.5"), le(2, -10, "Fill", "0.2"), le(3, 0, "FeeCorrection", "0.05")}, kinds: map[int64]execution.IntentKind{3: execution.ExitIntent}, entered: 10, exited: 10, fees: "0.75", exitFee: "0.25"},
	{name: "entry fee correction", entries: []execution.LedgerEntry{le(1, 10, "Fill", "0.5"), le(2, 0, "FeeCorrection", "0.05")}, kinds: map[int64]execution.IntentKind{2: execution.EntryIntent}, entered: 10, fees: "0.55", exitFee: "0"},
}

func foldAll(entries []execution.LedgerEntry, short bool, kinds map[int64]execution.IntentKind) (LotTotals, int64) {
	var t LotTotals
	var held int64
	for _, e := range entries {
		t.fold(e, short, kinds[e.ID])
		held += e.QuantityDelta
	}
	return t, held
}

// The Hub projection folds the lot from its first posting; the shared projection reads the totals at a snapshot,
// removes the unread tail and replays it. Both must agree at every split of the stream.
func TestProjectionKernelHubAndSharedStylesAgree(t *testing.T) {
	for _, tc := range projCases {
		t.Run(tc.name, func(t *testing.T) {
			full, held := foldAll(tc.entries, tc.short, tc.kinds)
			if full.Entered != tc.entered || full.Exited != tc.exited || !full.Fees.Equal(dnum.RequireFromString(tc.fees)) || !full.ExitFees.Equal(dnum.RequireFromString(tc.exitFee)) {
				t.Fatalf("fold = %+v", full)
			}
			for k := 0; k <= len(tc.entries); k++ {
				want, _ := foldAll(tc.entries[:k], tc.short, tc.kinds)
				var delta unreadDelta
				for _, e := range tc.entries[k:] {
					side := execution.OrderSide("")
					if e.QuantityDelta == 0 {
						side = execution.Buy
						if tc.kinds[e.ID] == execution.ExitIntent != tc.short {
							side = execution.Sell
						}
					}
					delta.add(e, side)
				}
				base, heldBase := delta.rewind(full, held, tc.short)
				if base.Entered != want.Entered || base.Exited != want.Exited || !base.Fees.Equal(want.Fees) || !base.ExitFees.Equal(want.ExitFees) {
					t.Fatalf("split %d: rewind %+v want %+v", k, base, want)
				}
				var heldWant int64
				for _, e := range tc.entries[:k] {
					heldWant += e.QuantityDelta
				}
				if heldBase != heldWant {
					t.Fatalf("split %d: held %d want %d", k, heldBase, heldWant)
				}
				for _, e := range tc.entries[k:] {
					base.fold(e, tc.short, tc.kinds[e.ID])
				}
				if base.Entered != full.Entered || base.Exited != full.Exited || !base.Fees.Equal(full.Fees) || !base.ExitFees.Equal(full.ExitFees) {
					t.Fatalf("split %d: replay %+v want %+v", k, base, full)
				}
				// the facade status is a function of the totals only, so both styles show the same order
				for i := k; i <= len(tc.entries); i++ {
					a, _ := foldAll(tc.entries[:i], tc.short, tc.kinds)
					b := want
					for _, e := range tc.entries[k:i] {
						b.fold(e, tc.short, tc.kinds[e.ID])
					}
					as, ae, aok := enterProgress(float64(a.Entered), 10)
					bs, be, bok := enterProgress(float64(b.Entered), 10)
					xs, xe, xok := exitProgress(a.Entered, a.Exited)
					ys, ye, yok := exitProgress(b.Entered, b.Exited)
					if as != bs || ae != be || aok != bok || xs != ys || xe != ye || xok != yok {
						t.Fatalf("split %d prefix %d: status differs", k, i)
					}
				}
			}
		})
	}
}

func TestExitProgressStatuses(t *testing.T) {
	for _, tc := range []struct {
		entered, exited int64
		status          int64
		ok              bool
	}{{10, 0, 0, false}, {10, 4, ormo.InOutStatusPartExit, true}, {10, 10, ormo.InOutStatusFullExit, true}} {
		status, _, ok := exitProgress(tc.entered, tc.exited)
		if status != tc.status || ok != tc.ok {
			t.Fatalf("%+v -> %d %v", tc, status, ok)
		}
	}
	if s, _, ok := enterProgress(5, 10); !ok || s != ormo.InOutStatusPartEnter {
		t.Fatal("partial entry")
	}
	if s, _, ok := enterProgress(10, 10); !ok || s != ormo.InOutStatusFullEnter {
		t.Fatal("full entry")
	}
}

func TestFeeKindOfRejectsAmbiguousAllocations(t *testing.T) {
	order := execution.OrderIntent{Side: execution.Sell}
	one := []execution.FillAllocation{{Strategy: "s", Lot: "l", Side: execution.Sell, Kind: execution.ExitIntent}}
	if side, kind, err := feeKindOf(one, order, "s", "l"); err != nil || kind != execution.ExitIntent || side != execution.Sell {
		t.Fatal(side, kind, err)
	}
	if _, _, err := feeKindOf(one, order, "s", "other"); err == nil {
		t.Fatal("missing allocation accepted")
	}
	both := append(one, execution.FillAllocation{Strategy: "s", Lot: "l", Side: execution.Sell, Kind: execution.EntryIntent})
	if _, _, err := feeKindOf(both, order, "s", "l"); err == nil {
		t.Fatal("ambiguous allocation accepted")
	}
	wrong := []execution.FillAllocation{{Strategy: "s", Lot: "l", Side: execution.Buy, Kind: execution.ExitIntent}}
	if _, _, err := feeKindOf(wrong, order, "s", "l"); err == nil {
		t.Fatal("side mismatch accepted")
	}
}

// One ladder plan drives both managers: the shared path resolves it from the lot's fill price through
// sharedProtectionSpecsForOrder, the Hub path journals the same tpLadder. Their take-profit spec sequence must match.
func TestTPLadderPlanIsSharedBetweenManagers(t *testing.T) {
	for _, short := range []bool{false, true} {
		t.Run(fmt.Sprintf("short=%v", short), func(t *testing.T) {
			req := strat.EnterReq{Short: short, TakeProfits: []strat.TakeProfitTarget{
				{Rate: 0.10, ExitRate: 0.5, Tag: "tp2"}, {Val: 5, ExitRate: 0.25, Tag: "tp1"}, {Price: 130, ExitRate: 0.25, Tag: "tp3"}}}
			od := &sharedTSOrder{Request: req}
			hub, err := NewTPLadder(&req, 100)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 3; i++ {
				got := protectionSpec(sharedProtectionSpecsForOrder(od, 100), execution.TakeProfitProtection)
				want := hub.TpSpec()
				if !sameTPSpec(got, want) {
					t.Fatalf("rung %d: shared %+v hub %+v", i, got, want)
				}
				rung, ok := od.activeRung()
				if !ok || rung.Tag != hub.Rungs[hub.Index].Tag {
					t.Fatalf("rung %d: active %v %v vs %v", i, rung, ok, hub.Rungs[hub.Index])
				}
				od.Ladder.Remaining = max(0, od.Ladder.Remaining-rung.ExitRate)
				od.Ladder.Index++
				hub.Advance()
			}
			if _, ok := od.activeRung(); ok {
				t.Fatal("ladder must be exhausted")
			}
		})
	}
}

func TestProtectionInfoFollowsOwnerOnlyForLatestView(t *testing.T) {
	req := &strat.EnterReq{StopLoss: 95, StopLossTag: "sl", TakeProfit: 110}
	owner := &execution.PendingOrder{
		Protections:      map[string]execution.EligibleIntent{"stop_loss": {Triggered: true}},
		ProtectionLevels: map[string]dnum.Dec{"stop_loss": dnum.NewFromInt(97)},
	}
	plain := protectionInfo(req, nil, nil)
	if plain[ormo.OdInfoStopLoss].Price != 95 || plain[ormo.OdInfoStopLoss].Hit || plain[ormo.OdInfoTakeProfit].Price != 110 {
		t.Fatalf("request view: %+v", plain)
	}
	latest := protectionInfo(req, nil, owner)
	if sl := latest[ormo.OdInfoStopLoss]; sl.Price != 97 || !sl.Hit || sl.Tag != "sl" {
		t.Fatalf("owner view: %+v", sl.ExitTrigger)
	}
}
