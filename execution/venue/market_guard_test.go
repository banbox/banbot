package venue

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func paperOrderIntent(id string, inst ledger.Instrument, side ledger.OrderSide, steps int64, price, limit string, at int64) ledger.OrderIntent {
	o := ledger.OrderIntent{ID: id, PlanID: "p", Instrument: inst, Side: side, Steps: steps, SubmitAtMS: at,
		Observation: ledger.ExecutionObservation{Price: bd(price), Bid: bd(price), Ask: bd(price), AtMS: at, ValidUntilMS: at + 1000}}
	if limit != "" {
		o.Limit = bd(limit)
	}
	return o
}

// The simulated venue obeys the price band, the instrument status and the session, all from supplied data.
func TestPaperMatcherGuards(t *testing.T) {
	inst := aShare(t)
	ctx := context.Background()
	venue, err := NewPaperAdapter(bd("100000"), bd("0.001"), dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	const day = int64(1704160000000)
	quote := func(price string, at int64) ledger.VisibleQuote {
		return ledger.VisibleQuote{Bid: bd(price), Ask: bd(price), AtMS: at, ReceivedMS: at, ValidUntilMS: at + 1000}
	}
	// limit-up lock: a buy at the upper limit does not fill, it rests; a market buy is rejected
	if err := venue.SetMarketState(t.Context(), inst.ID, ledger.MarketState{LimitUp: 11, LimitDown: 9}); err != nil {
		t.Fatal(err)
	}
	receipt, err := venue.Submit(ctx, paperOrderIntent("lock-limit", inst, ledger.Buy, 100, "11", "11", day), "c1")
	if err != nil || receipt.Rejected || len(receipt.Fills) != 0 {
		t.Fatalf("limit buy at limit-up must rest: %+v %v", receipt, err)
	}
	receipt, err = venue.Submit(ctx, paperOrderIntent("lock-market", inst, ledger.Buy, 100, "11", "", day), "c2")
	if err != nil || !receipt.Rejected {
		t.Fatalf("market buy at limit-up must be rejected: %+v %v", receipt, err)
	}
	if ids, err := venue.AdvanceQuote(ctx, inst.ID, quote("11", day+10), day+10); err != nil || len(ids) != 0 {
		t.Fatalf("still locked: %v %v", ids, err)
	}
	// a sell at the upper limit is not blocked (no position here, so check the guard itself)
	if verdict, code := inst.GuardFill(ledger.Sell, false, 11, ledger.MarketState{LimitUp: 11, LimitDown: 9}); verdict != ledger.FillAllowed {
		t.Fatal(verdict, code)
	}
	if verdict, code := inst.GuardFill(ledger.Sell, false, 9, ledger.MarketState{LimitUp: 11, LimitDown: 9}); verdict != ledger.FillDeferred || code != "limit_down" {
		t.Fatal(verdict, code)
	}
	// the next day's band: the resting order fills at its limit with the rule set's fees, not the flat rate
	venue.SetMarketState(t.Context(), inst.ID, ledger.MarketState{LimitUp: 12.1, LimitDown: 9.9})
	if ids, err := venue.AdvanceQuote(ctx, inst.ID, quote("10.9", day+20), day+20); err != nil || len(ids) != 1 {
		t.Fatalf("unlocked: %v %v", ids, err)
	}
	fill := venue.lastFill
	if fill.Fees == nil || !fill.Price.Equal(bd("11")) {
		t.Fatalf("fill %+v", fill)
	}
	wantFee(t, "rule fees", *fill.Fees, "5.01", "5", "0", "0.01", "0", "0")

	// suspension rejects; a closed session defers; an auction defers
	venue.SetMarketState(t.Context(), inst.ID, ledger.MarketState{Status: rule.StatusSuspended})
	if receipt, _ = venue.Submit(ctx, paperOrderIntent("suspended", inst, ledger.Buy, 100, "10", "10", day+30), "c3"); !receipt.Rejected {
		t.Fatal("suspended instrument accepted an order")
	}
	venue.SetMarketState(t.Context(), inst.ID, ledger.MarketState{OutOfSession: true})
	if receipt, _ = venue.Submit(ctx, paperOrderIntent("closed", inst, ledger.Buy, 100, "10", "10", day+40), "c4"); receipt.Rejected || len(receipt.Fills) != 0 {
		t.Fatalf("out of session: %+v", receipt)
	}
	if ids, _ := venue.AdvanceQuote(ctx, inst.ID, quote("10", day+50), day+50); len(ids) != 0 {
		t.Fatal("filled outside the session")
	}
	venue.SetMarketState(t.Context(), inst.ID, ledger.MarketState{Session: calendar.KindRegular})
	if ids, _ := venue.AdvanceQuote(ctx, inst.ID, quote("10", day+60), day+60); len(ids) != 1 {
		t.Fatal("regular session must fill the resting order")
	}
	if verdict, code := inst.GuardFill(ledger.Buy, true, 10, ledger.MarketState{Session: calendar.KindOpenAuc}); verdict != ledger.FillDeferred || code != ledger.GuardAuction {
		t.Fatal("call auction must defer", verdict, code)
	}
	if verdict, _ := inst.GuardFill(ledger.Sell, false, 10, ledger.MarketState{Status: rule.StatusCloseOnly}); verdict != ledger.FillAllowed {
		t.Fatal("close-only allows reductions")
	}
	if verdict, code := inst.GuardFill(ledger.Buy, true, 10, ledger.MarketState{Status: rule.StatusCloseOnly}); verdict != ledger.FillRefused || code != "close_only" {
		t.Fatal(verdict, code)
	}
	if verdict, _ := testSpotInstrument().GuardFill(ledger.Buy, true, 10, ledger.MarketState{Status: rule.StatusSuspended, LimitUp: 1}); verdict != ledger.FillAllowed {
		t.Fatal("plain instruments are not guarded")
	}
	// a stored intent has lost its rule set and is never matched as a plain instrument
	if _, err := venue.Submit(ctx, paperOrderIntent("unbound", storepkg.StripRules(inst), ledger.Buy, 100, "10", "", day+70), "c5"); !errors.Is(err, ledger.ErrRulesUnbound) {
		t.Fatalf("unbound rules: %v", err)
	}
}

// BarLimits reads the band from the series row; a missing calendar leaves the session unknown.
func TestBarLimitsAndSessionState(t *testing.T) {
	if up, down := ledger.BarLimits(map[string]any{"limit_up": int64(12), "limit_down": "x"}); up != 12 || down != 0 {
		t.Fatal(up, down)
	}
	if state := (ledger.MarketState{}).SessionState(nil, 1); state.OutOfSession || state.Session != "" {
		t.Fatal("no calendar leaves the session unknown")
	}
}

// Live: a venue order of a market with open/close flags carries banexg.ParamOffset from the ledger's split,
// and a venue position report keeps each side with today's quantity.
func TestBanexgOffsetsAndTwoSidedPositions(t *testing.T) {
	inst := cnFuture(t, "rb2410", "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
	stock := aShare(t)
	key := ledger.AccountKey{VenueSessionIdentity: "ctp", Account: "cn", SettlementDomain: "CNY"}
	store, err := storepkg.OpenStore(filepath.Join(t.TempDir(), "execution.db"), key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	exchange := &fakeBanexgSession{balances: &banexg.Balances{Total: map[string]float64{"CNY": 1000000}}}
	proof := BanexgExecutionProof{Account: key, EvidenceID: "verified-test-session", ContextBound: true, StableClientID: true, QueryClientID: true, CompleteCumulativeReports: true, CompleteAccountSnapshot: true, SettledCash: true, NetLinearPositions: true}
	config := BanexgAdapterConfig{Account: key, Store: store, Transport: &verifiedTestTransport{proof: proof},
		Instruments: []BanexgInstrument{{Symbol: "rb2410", Instrument: inst}, {Symbol: "600519.SH", Instrument: stock}}}
	ctx := context.Background()
	if _, err := NewBanexgAdapter(ctx, exchange, config); !errors.Is(err, ledger.ErrUnsupported) {
		t.Fatalf("two-sided instrument without the session proof: %v", err)
	}
	foreign := config
	foreign.Instruments = []BanexgInstrument{{Symbol: "ESZ4", Instrument: bookInstrument(t, "ESZ4", "us_future", rule.Spec{Symbol: "ESZ4", Scope: "XCME", Asset: "future", Kind: rule.KindFuture, Product: "ES", Quote: "USD", Settle: "USD", Multiplier: 50, Tick: 0.25, Delivery: "cash"}, 2, nil)}}
	if _, err := NewBanexgAdapter(ctx, exchange, foreign); !errors.Is(err, ledger.ErrUnsupported) {
		t.Fatalf("instrument settled outside the account's settlement domain: %v", err)
	}
	proof.TwoSidedPositions = true
	config.Transport = &verifiedTestTransport{proof: proof}
	adapter, err := NewBanexgAdapter(ctx, exchange, config)
	if err != nil {
		t.Fatal(err)
	}
	var sent []map[string]any
	exchange.create = func(symbol, kind, side string, amount, price float64, params map[string]any) (*banexg.Order, *errs.Error) {
		sent = append(sent, params)
		return &banexg.Order{ID: "venue-" + symbol, ClientOrderID: params[banexg.ParamClientOrderId].(string), Status: banexg.OdStatusOpen}, nil
	}
	for n, tc := range []struct {
		inst   ledger.Instrument
		offset rule.Offset
		reduce bool
		want   any
	}{{inst, rule.OffsetOpen, false, banexg.OffsetOpen}, {inst, rule.OffsetCloseToday, true, banexg.OffsetCloseToday}, {inst, rule.OffsetCloseYesterday, true, banexg.OffsetCloseYesterday}, {stock, rule.OffsetNone, false, nil}} {
		intent := ledger.OrderIntent{ID: "o", PlanID: "p", Instrument: tc.inst, Side: ledger.Buy, Steps: 100, Offset: tc.offset, ReduceOnly: tc.reduce}
		if _, err := adapter.Submit(ctx, intent, "client-"+string(rune('a'+n))); err != nil {
			t.Fatal(err)
		}
		params := sent[len(sent)-1]
		if offset, has := params[banexg.ParamOffset]; tc.want == nil && has || tc.want != nil && offset != tc.want {
			t.Fatalf("offset param %v, want %v", params, tc.want)
		}
		if _, has := params[banexg.ParamReduceOnly]; has != (tc.want == nil) {
			t.Fatalf("reduce-only and offset are alternatives: %v", params)
		}
	}
	exchange.positions = []*banexg.Position{
		{Symbol: "rb2410", Hedged: true, Side: banexg.PosSideLong, Contracts: 15, Today: 5},
		{Symbol: "rb2410", Hedged: true, Side: banexg.PosSideShort, Contracts: 4, Today: 4},
		{Symbol: "600519.SH", Side: banexg.PosSideLong, Contracts: 300, Today: 100},
	}
	snapshot, err := adapter.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	future, share := snapshot.Buckets[inst.ID], snapshot.Buckets[stock.ID]
	if snapshot.Positions[inst.ID] != 11 || future.Long == nil || *future.Long != (ledger.VenueSide{Total: 15, Today: 5, TodayKnown: true}) || *future.Short != (ledger.VenueSide{Total: 4, Today: 4, TodayKnown: true}) {
		t.Fatalf("two-sided report %+v", snapshot)
	}
	if snapshot.Positions[stock.ID] != 300 || share.Long.TodayKnown || share.Short != nil {
		t.Fatalf("one-way report %+v", share)
	}
	exchange.positions = append(exchange.positions, &banexg.Position{Symbol: "rb2410", Hedged: true, Side: banexg.PosSideLong, Contracts: 1})
	if _, err := adapter.Snapshot(ctx); err == nil {
		t.Fatal("duplicate side accepted")
	}
	exchange.positions = []*banexg.Position{{Symbol: "600519.SH", Hedged: true, Side: banexg.PosSideLong, Contracts: 300}}
	if _, err := adapter.Snapshot(ctx); err == nil {
		t.Fatal("two-sided report on a one-way instrument accepted")
	}

	// the reconciled report restates the book's buckets; a side total that disagrees fails it
	if err := store.BindInstruments(inst); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyCashEvent(ctx, ledger.CashEvent{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: bd("1000000"), Postings: []ledger.CashPosting{{Amount: bd("1000000")}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyExternalPosition(ctx, storepkg.ExternalPositionEvent{ID: "ext", Kind: ledger.ExternalCashChange, Instrument: storepkg.StripRules(inst), Side: ledger.Buy, Steps: 15, Price: bd("3500"), AtMS: 5}); err != nil {
		t.Fatal(err)
	}
	limit := bd("100000000")
	if err := store.RegisterAccountPolicy(ctx, storepkg.AccountPolicy{Version: "v1", Currency: "CNY", MarginRate: bd("0.2"), MaxAccountMargin: limit, MaxVirtualGross: limit, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"a": limit}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AttributeExternal(ctx, storepkg.ExternalAttribution{ID: "attr", Strategy: "a", Lot: "lot", Instrument: storepkg.StripRules(inst), ExpectedSignedSteps: 15, AtMS: 6}); err != nil {
		t.Fatal(err)
	}
	positions := map[string]int64{inst.ID: 15}
	bad := storepkg.AccountReconciliation{ID: "r-bad", AccountCash: bd("1000000"), Positions: positions, AtMS: 7,
		Buckets: map[string]ledger.VenuePosition{inst.ID: {Long: &ledger.VenueSide{Total: 16, Today: 5, TodayKnown: true}, Short: &ledger.VenueSide{Total: 1, TodayKnown: true}}}}
	if _, err := store.Reconcile(ctx, bad); !errors.Is(err, storepkg.ErrReconciliationPositionMismatch) {
		t.Fatalf("side totals that disagree with the book: %v", err)
	}
	good := storepkg.AccountReconciliation{ID: "r-good", AccountCash: bd("1000000"), Positions: positions, AtMS: 8,
		Buckets: map[string]ledger.VenuePosition{inst.ID: {Long: &ledger.VenueSide{Total: 15, Today: 5, TodayKnown: true}}}}
	if applied, err := store.Reconcile(ctx, good); err != nil || !applied {
		t.Fatal(applied, err)
	}
	if err := store.BookView(ctx, func(b *ledger.Book) error {
		if p := b.Position(inst.ID); p.Long.Today != 5 || p.Long.Yesterday != 10 {
			t.Fatalf("buckets restated from the venue: %+v", p.Long)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A net perpetual on a session proven two-sided (the exchange account is in hedge mode) is refused at construction:
// the venue would refuse every one of its orders, and its venue positions could not be read as one net position.
func TestBanexgNetPerpetualOnHedgeSessionIsRefused(t *testing.T) {
	perp := ledger.Instrument{ID: "BTC/USDT:USDT", Version: "v1", Valuation: ledger.ValuationLinearPerpetual, SettlementCurrency: "USDT",
		QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
	key := ledger.AccountKey{VenueSessionIdentity: "binance", Account: "acc", SettlementDomain: "USDT"}
	store, err := storepkg.OpenStore(filepath.Join(t.TempDir(), "execution.db"), key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	exchange := &fakeBanexgSession{balances: &banexg.Balances{Total: map[string]float64{"USDT": 1000}}}
	proof := BanexgExecutionProof{Account: key, EvidenceID: "verified-test-session", ContextBound: true, StableClientID: true, QueryClientID: true, CompleteCumulativeReports: true, CompleteAccountSnapshot: true, SettledCash: true, NetLinearPositions: true}
	config := BanexgAdapterConfig{Account: key, Store: store, Transport: &verifiedTestTransport{proof: proof}, Instruments: []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: perp}}}
	if _, err := NewBanexgAdapter(context.Background(), exchange, config); err != nil {
		t.Fatalf("a net perpetual on a one-way session: %v", err)
	}
	proof.TwoSidedPositions = true
	config.Transport = &verifiedTestTransport{proof: proof}
	if _, err := NewBanexgAdapter(context.Background(), exchange, config); !errors.Is(err, ledger.ErrUnsupported) || !strings.Contains(err.Error(), "hedge mode") {
		t.Fatalf("a net perpetual on a hedge-mode session: %v", err)
	}
}
