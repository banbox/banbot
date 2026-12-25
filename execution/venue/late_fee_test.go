package venue

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
)

// A resting order fills again long after its first fee was booked: the fee is read at once and, while the venue
// does not state it yet, a shortfall of its size does not count as unexplained.
func TestLateFillFeeIsBookedNotMismatched(t *testing.T) {
	for _, wait := range []time.Duration{16 * time.Minute, 24 * time.Hour} {
		t.Run(wait.String(), func(t *testing.T) { lateFillFee(t, wait) })
	}
}

func lateFillFee(t *testing.T, wait time.Duration) {
	c := struct{ venue, path string }{"gate", "futures/usdt/my_trades_timerange"}
	var fill contractFill
	for _, f := range contractFills {
		if f.venue == "gate" {
			fill = f
		}
	}
	v := newContractVenue(t, "gate", fill.marketType, contractVenueFixtures["gate"])
	symbol := v.symbolOf(fill.symbol)
	instrument, err := InstrumentFromBanexgMarket("BTC", v.market(t, symbol), &banexg.Currency{Code: fill.settle, Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}, BanexgRules{Venue: "gate", Resolve: cryptoRules})
	if err != nil {
		t.Fatal(err)
	}
	steps, err := quantitySteps(fill.amount, instrument)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := ledger.AccountKey{VenueSessionIdentity: "paper", Account: "default", SettlementDomain: fill.settle}
	s, err := storepkg.NewMemoryStore(key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	order := ledger.OrderIntent{ID: "o", PlanID: "p", Instrument: instrument, Side: ledger.Buy, Steps: steps,
		Observation: ledger.ExecutionObservation{Price: intentPrice("60000"), AtMS: 10, ValidUntilMS: 1000, Bar: 5},
		Allocations: []ledger.FillAllocation{{ID: "a", IntentID: "i", Strategy: "s", Lot: "l", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: steps}}}
	plan := ledger.Plan{ID: "p", Sequence: 1, DecisionMS: 10, ExpiresMS: 1000, Intents: []ledger.EligibleIntent{{ID: "i", Account: key, Strategy: "s", Lot: "l", Instrument: "BTC", Kind: ledger.EntryIntent, Side: ledger.Buy, QuantitySteps: steps, State: ledger.Eligible, Conditions: ledger.IntentConditions{CreatedBar: 5}}}}
	if err := s.SavePlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if err := s.PrepareOrder(ctx, order, 10); err != nil {
		t.Fatal(err)
	}
	registry := &account.AccountRegistry{}
	handle, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close() })
	acknowledge := &fakeExecutionAdapter{submit: func(context.Context, ledger.OrderIntent, string) (ledger.SubmitReceipt, error) {
		return ledger.SubmitReceipt{ExchangeID: "1"}, nil
	}}
	executor := &account.OwnerExecutor{Store: s, Handle: handle, Token: handle.Token(), Adapter: acknowledge}
	if err := executor.Send("o", 11); err != nil {
		t.Fatal(err)
	}
	stored, err := s.Order(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	path, _ := fill.answer(stored.ClientID)
	newAdapter := func() *BanexgAdapter {
		a := &BanexgAdapter{exchange: v.exchange, byID: map[string]BanexgInstrument{"BTC": {Symbol: symbol, Instrument: instrument}},
			config: BanexgAdapterConfig{Account: key, Transport: directTransport{}}}
		a.store.Store(s)
		return a
	}
	adapter := newAdapter()

	answer := func(left, status string) string {
		return `{"id":1,"contract":"BTC_USDT","size":500,"left":` + left + `,"fill_price":"60000","price":"60000","tif":"gtc","status":"` + status + `","finish_as":"filled","text":"` + stored.ClientID + `","create_time":1700000000,"finish_time":1700000001}`
	}
	trade := func(id, size, fee string) string {
		return `{"trade_id":"` + id + `","create_time":1700000000.1,"contract":"BTC_USDT","order_id":"1","size":"` + size + `","price":"60000","fee":"` + fee + `","role":"taker"}`
	}
	v.replies[path] = answer("300", "open")
	result, err := adapter.Query(ctx, stored.ClientID, "1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyFill(ctx, result.Receipt.Fills[0]); err != nil {
		t.Fatal(err)
	}
	v.replies[c.path] = "[" + trade("71", "200", "0.6") + "]"
	for range 3 {
		reports, err := adapter.CompleteFees(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range reports {
			if _, err := s.ApplyFill(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
	}
	// time passes with the order resting, then the rest fills; the venue's fill list lags
	age := func(by time.Duration) {
		list, err := adapter.pendingFees(ctx)
		if err != nil {
			t.Fatal(err)
		}
		p := list["o"]
		p.ListedMS -= by.Milliseconds()
		list["o"] = p
		if err := adapter.savePendingFees(ctx, list); err != nil {
			t.Fatal(err)
		}
	}
	age(wait)
	if got := adapter.LateFees(ctx).Allowance; !got.IsZero() {
		t.Fatalf("allowance with every fee booked = %s", got)
	}
	v.replies[path] = answer("0", "finished")
	result, err = adapter.Query(ctx, stored.ClientID, "1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyFill(ctx, result.Receipt.Fills[0]); err != nil {
		t.Fatal(err)
	}
	// the further fill restarted the wait
	if !adapter.FeesOutstanding(ctx) {
		t.Fatal("the fee of the further fill is not outstanding")
	}
	age(wait)
	if _, err := adapter.CompleteFees(ctx); err == nil {
		t.Fatal("expected the incomplete fill list to be reported")
	}
	// the bound is the venue's highest futures fee of the filled value (3000 * 0.00075) less the fee booked
	if got := adapter.LateFees(ctx); !got.Allowance.Equal(intentPrice("1.65")) || got.Orders != 1 || got.SinceMS == 0 {
		t.Fatalf("late fees = %+v", got)
	}
	// a venue that states its fees on the order gets no allowance
	rate := lateFeeRates["gate"]
	delete(lateFeeRates, "gate")
	if got := adapter.LateFees(ctx); !got.Allowance.IsZero() {
		t.Fatalf("allowance outside the late-fee venues: %+v", got)
	}
	lateFeeRates["gate"] = rate
	// past the window nothing explains the difference any more: the normal mismatch follows
	age(feeLateWait)
	if got := adapter.LateFees(ctx); !got.Allowance.IsZero() {
		t.Fatalf("allowance after the window: %+v", got)
	}
	age(-feeLateWait)
	if got := adapter.LateFees(ctx).Allowance; !got.GreaterThan(intentPrice("0.9")) {
		t.Fatalf("allowance %s does not cover the unread fee", got)
	}
	v.replies[c.path] = "[" + trade("71", "200", "0.6") + "," + trade("72", "300", "0.9") + "]"
	delete(adapter.feeRetries, "o")
	booked := 0
	for range 3 {
		reports, err := adapter.CompleteFees(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range reports {
			if _, err := s.ApplyFill(ctx, r); err != nil {
				t.Fatal(err)
			}
			booked++
		}
	}
	stored, err = s.Order(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	if booked != 1 || !stored.ReportedFee.Equal(intentPrice("1.5")) || !adapter.LateFees(ctx).Allowance.IsZero() {
		t.Fatalf("booked=%d fee=%s allowance=%s", booked, stored.ReportedFee, adapter.LateFees(ctx).Allowance)
	}
	// an unstated fee stops explaining anything after feeLateWait
	list, _ := adapter.pendingFees(ctx)
	if len(list) != 0 {
		t.Fatalf("list = %v", list)
	}
}

// The reconciliation accepts venue cash short by at most the unread fees, and nothing else.
func TestReconcileFeeAllowance(t *testing.T) {
	ctx := context.Background()
	key := ledger.AccountKey{VenueSessionIdentity: "paper", Account: "default", SettlementDomain: "USDT"}
	s, err := storepkg.NewMemoryStore(key)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	allowance := intentPrice("5")
	for i, c := range []struct {
		cash string
		ok   bool
	}{{"-5", true}, {"-6", false}, {"1", false}} {
		_, err := s.Reconcile(ctx, storepkg.AccountReconciliation{ID: "r" + string(rune('a'+i)), AccountCash: intentPrice(c.cash), FeeAllowance: &allowance, AtMS: 1})
		if (err == nil) != c.ok {
			t.Fatalf("cash %s: err = %v", c.cash, err)
		}
	}
}
