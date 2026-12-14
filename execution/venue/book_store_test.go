package venue

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
)

type ruleAccount struct {
	t      *testing.T
	borrow *account.SharedAccountBorrow
	venue  *PaperAdapter
	store  *storepkg.Store
	price  map[string]string
	at     int64
	plans  int
}

// ruleService is a shared paper account in CNY trading rule-bound instruments: strategies a and b hold
// 500,000 each.
func ruleService(t *testing.T, memory bool, instruments ...ledger.Instrument) *ruleAccount {
	t.Helper()
	return ruleServiceIn(t, memory, "CNY", nil, instruments...)
}

// ruleServiceIn is ruleService for an account whose settlement domain (base currency) is domain; fx values
// instruments settled in another currency.
func ruleServiceIn(t *testing.T, memory bool, domain string, fx ledger.FXRates, instruments ...ledger.Instrument) *ruleAccount {
	t.Helper()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(ledger.AccountKey{VenueSessionIdentity: "paper", Account: "rules", SettlementDomain: domain})
	if err != nil {
		t.Fatal(err)
	}
	venue, err := NewPaperAdapter(bd("1000000"), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	opts := account.SharedExecutionOptions{Memory: memory, Adapter: venue, AuthoritativeSnapshot: true, FX: fx}
	if !memory {
		opts.StorePath = filepath.Join(t.TempDir(), "execution.db")
		opts.SenderLeaseDir = t.TempDir()
	}
	service, err := account.NewSharedAccount(owner, opts)
	if err != nil {
		t.Fatal(err)
	}
	borrow := service.Borrow()
	t.Cleanup(func() { borrow.Release(); registry.Close(); service.Close() })
	a := &ruleAccount{t: t, borrow: borrow, venue: venue, store: service.AccountStore, price: map[string]string{}, at: 1704160000000}
	if err := a.store.BindInstruments(instruments...); err != nil {
		t.Fatal(err)
	}
	for _, event := range []ledger.CashEvent{{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: bd("1000000"), Postings: []ledger.CashPosting{{Amount: bd("1000000")}}},
		{ID: "capital", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Strategy: "a", Amount: bd("500000")}, {Strategy: "b", Amount: bd("500000")}, {Amount: bd("-1000000")}}}} {
		if _, err := a.store.ApplyCashEvent(context.Background(), event); err != nil {
			t.Fatal(err)
		}
	}
	if err := borrow.Reconcile("ready", 0); err != nil {
		t.Fatal(err)
	}
	limit := bd("100000000")
	if err := borrow.RegisterRiskPolicy("v1", ledger.PortfolioRisk{MarginRate: bd("0.2"), MaxAccountMargin: limit, MaxVirtualGross: limit, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"a": limit, "b": limit}}); err != nil {
		t.Fatal(err)
	}
	if err := borrow.RegisterAccountQuotes(instruments, func(_ context.Context, id string, now int64) (ledger.VisibleQuote, error) {
		return a.quote(id, now), nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	return a
}

func (a *ruleAccount) quote(id string, at int64) ledger.VisibleQuote {
	p := bd(a.price[id])
	return ledger.VisibleQuote{Bid: p, Ask: p, AtMS: at, ReceivedMS: at, ValidUntilMS: 1 << 50, Bar: at}
}

// target moves strategy's lot of inst to steps at price and returns the venue orders it sent.
func (a *ruleAccount) target(strategy ledger.StrategyID, inst ledger.Instrument, steps int64, price string) ([]ledger.OrderIntent, error) {
	a.t.Helper()
	a.price[inst.ID] = price
	a.at += 10
	a.plans++
	plan := fmt.Sprintf("plan-%03d", a.plans)
	request := account.StrategyRebalance{Strategy: strategy, PlanID: plan, DecisionMS: a.at, ExpiresMS: 1 << 50, Mode: account.StrategyTargetsFull,
		Requests: []ledger.InstrumentRebalance{{Instrument: inst, Targets: []ledger.ExecutableTarget{{Strategy: strategy, Lot: "lot", SignedSteps: steps}}, Quote: a.quote(inst.ID, a.at)}}}
	if err := a.borrow.RebalanceStrategy(request, a.at+1); err != nil {
		return nil, err
	}
	latest, err := a.borrow.LatestPlan(context.Background())
	if err != nil {
		a.t.Fatal(err)
	}
	var orders []ledger.OrderIntent
	a.venue.mu.Lock()
	for n := 0; ; n++ {
		order, ok := a.venue.orders[fmt.Sprintf("%s-%s-%02d", latest.ID, inst.ID, n)]
		if !ok {
			break
		}
		orders = append(orders, order.intent)
	}
	a.venue.mu.Unlock()
	return orders, nil
}

// event applies a ledger event to the account and its simulated venue together.
func (a *ruleAccount) event(ev ledger.BookEvent) {
	a.t.Helper()
	if applied, err := a.borrow.ApplyBookEvent(ev); err != nil || !applied {
		a.t.Fatalf("%s: applied=%v err=%v", ev.Kind, applied, err)
	}
}

func (a *ruleAccount) view(fn func(*ledger.Book)) {
	a.t.Helper()
	if err := a.store.BookView(context.Background(), func(b *ledger.Book) error { fn(b); return nil }); err != nil {
		a.t.Fatal(err)
	}
}

// settled checks the invariant that ties the two ledgers together: the Book's cash in the settlement domain
// (available + unsettled) is the account cash the strategy ledger and the venue reconcile to.
func (a *ruleAccount) settled(want string) {
	a.t.Helper()
	snapshot, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		a.t.Fatal(err)
	}
	wantDec(a.t, "account cash", snapshot.AccountSettledCash, want)
	a.view(func(b *ledger.Book) { wantDec(a.t, "book cash", b.Cash(a.store.Key.SettlementDomain).Total(), want) })
	a.at += 10
	if err := a.borrow.Reconcile(fmt.Sprintf("reconcile-%d", a.at), a.at); err != nil {
		a.t.Fatalf("venue reconciliation: %v", err)
	}
}

func eachBackend(t *testing.T, run func(t *testing.T, memory bool)) {
	for _, memory := range []bool{false, true} {
		name := "SQLite"
		if memory {
			name = "MemoryStore"
		}
		t.Run(name, func(t *testing.T) { run(t, memory) })
	}
}

// An A-share through the whole account path on both backends: rule-set admission, rule fees itemised per
// fill, the T+1 sell lock, T+1 cash, explicit day rolls, idempotent settlement events.
func TestStoreAShareThroughSharedAccount(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := aShare(t)
		a := ruleService(t, memory, inst)
		ctx := context.Background()
		a.event(ledger.BookEvent{ID: "roll-0102", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240102})

		var rejection *ledger.OrderRejection
		if _, err := a.target("a", inst, 250, "10"); !errors.As(err, &rejection) || rejection.Code != "below_lot" {
			t.Fatalf("off-lot buy: %v", err)
		}
		orders, err := a.target("a", inst, 300, "10")
		if err != nil || len(orders) != 1 || orders[0].Offset != rule.OffsetNone {
			t.Fatal(orders, err)
		}
		a.settled("996994.97") // 1,000,000 - 3,000 - 5 commission - 0.03 transfer
		page, next, err := a.store.BookJournalPage(ctx, "", 100)
		if err != nil || next != "" {
			t.Fatal(err, next)
		}
		var fill *ledger.BookEntry
		for n := range page {
			if page[n].Kind == "Trade" {
				fill = &page[n]
			}
		}
		if fill == nil || fill.Fee == nil || fill.Today != 300 || fill.Offset != "open" {
			t.Fatalf("fill journal %+v", page)
		}
		wantFee(t, "journal", *fill.Fee, "5.03", "5", "0", "0.03", "0", "0")
		if byEvent, err := a.store.BookJournal(ctx, fill.EventID); err != nil || len(byEvent) != 1 {
			t.Fatalf("journal by event %+v %v", byEvent, err)
		}
		a.view(func(b *ledger.Book) {
			if p := b.Position(inst.ID); p.Long.Today != 300 || p.Long.Sellable() != 0 || !p.Long.Cost.Equal(bd("3000")) {
				t.Fatalf("book position %+v", p.Long)
			}
			_, err := b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 300, Price: 10})
			wantReject(t, err, "not_sellable")
		})
		if _, err := a.target("a", inst, 0, "10"); !errors.As(err, &rejection) || rejection.Code != "not_sellable" {
			t.Fatalf("same-day sell: %v", err)
		}
		a.settled("996994.97")

		a.event(ledger.BookEvent{ID: "roll-0103", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240103})
		a.event(ledger.BookEvent{ID: "div", Kind: ledger.EventDividend, Instrument: inst.ID, PerUnit: bd("0.5")})
		if _, err := a.target("a", inst, 0, "11"); err != nil {
			t.Fatal(err)
		}
		a.settled("1000288.29") // + 3,300 - 5 commission - 1.65 stamp duty - 0.03 transfer
		a.view(func(b *ledger.Book) {
			cash := b.Cash("CNY")
			wantDec(t, "available", cash.Available, "996994.97")
			wantDec(t, "unsettled", cash.UnsettledTotal(), "3293.32")
			wantDec(t, "receivable", cash.Receivable, "150")
			if _, err := b.Apply(ledger.BookEvent{ID: "wd", Kind: ledger.EventWithdraw, Currency: "CNY", Amount: bd("997000")}); !errors.Is(err, ledger.ErrInsufficientCash) {
				t.Fatalf("unsettled cash is not withdrawable: %v", err)
			}
		})
		roll := ledger.BookEvent{ID: "roll-0104", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240104}
		a.event(roll)
		if applied, err := a.store.ApplyBookEvent(ctx, roll); err != nil || applied {
			t.Fatalf("replayed roll: %v %v", applied, err)
		}
		roll.TradingDay = 20240105
		if _, err := a.store.ApplyBookEvent(ctx, roll); err == nil {
			t.Fatal("settlement event identity reused with another payload")
		}
		a.event(ledger.BookEvent{ID: "div-pay", Kind: ledger.EventDividendPay, Ref: "div"})
		a.settled("1000438.29")
		a.view(func(b *ledger.Book) {
			cash := b.Cash("CNY")
			wantDec(t, "all settled", cash.Available, "1000438.29")
			wantDec(t, "no receivable", cash.Receivable, "0")
			if b.TradingDay("cn_stock") != 20240104 {
				t.Fatal("trading day not stored")
			}
		})
		snapshot, _ := a.borrow.Snapshot(ctx)
		// the dividend belongs to the strategy that held the shares at the ex-date, though it sold them since
		wantDec(t, "nothing unassigned", snapshot.UnassignedCash, "0")
		wantDec(t, "holder at the ex-date", snapshot.SyntheticStrategyCash["a"], "500438.29")
		wantDec(t, "other strategy", snapshot.SyntheticStrategyCash["b"], "500000")
		totals, err := a.borrow.StrategyTotals(ctx, "a")
		if err != nil {
			t.Fatal(err)
		}
		wantDec(t, "strategy fees", totals.Fees, "11.71")

		// external cash of the settlement domain keeps its own path; a share has no expiry
		if _, err := a.store.ApplyBookEvent(ctx, ledger.BookEvent{ID: "x3", Kind: ledger.EventDeposit, Currency: "CNY", Amount: bd("1")}); !errors.Is(err, ledger.ErrUnsupported) {
			t.Fatalf("settlement-domain deposit as a book event: %v", err)
		}
		if _, err := a.store.ApplyBookEvent(ctx, ledger.BookEvent{ID: "x2", Kind: ledger.EventExpiry, Instrument: inst.ID, Price: bd("1"), AtMS: a.at}); !errors.Is(err, ledger.ErrNotApplicable) {
			t.Fatalf("expiry of a share: %v", err)
		}
	})
}

// China futures through the account path: venue orders carry open / close-yesterday / close-today, a daily
// mark is realised per strategy lot, the night session's opens are today's bucket of the next trading day.
func TestStoreChinaFuturesOffsetsAndDailyMark(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := cnFuture(t, "rb2410", "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
		a := ruleService(t, memory, inst)
		ctx := context.Background()
		a.event(ledger.BookEvent{ID: "roll-0102", Kind: ledger.EventRollDay, Calendar: "cn_future", TradingDay: 20240102})
		orders, err := a.target("a", inst, 10, "3500")
		if err != nil || len(orders) != 1 || orders[0].Offset != rule.OffsetOpen {
			t.Fatal(orders, err)
		}
		a.settled("999965") // 35 commission
		if variation, err := a.venue.MarkToMarket(context.Background(), inst.ID, bd("3520")); err != nil || !variation.Equal(bd("2000")) {
			t.Fatal(variation, err)
		}
		a.event(ledger.BookEvent{ID: "mtm-0102", Kind: ledger.EventMarkToMarket, Instrument: inst.ID, Price: bd("3520")})
		a.settled("1001965")
		snapshot, _ := a.borrow.Snapshot(ctx)
		for _, lot := range snapshot.Lots {
			if lot.Strategy == "a" && !lot.CostBasis.Equal(bd("352000")) {
				t.Fatalf("lot basis must move to the settlement price: %s", lot.CostBasis)
			}
		}
		a.event(ledger.BookEvent{ID: "roll-0103", Kind: ledger.EventRollDay, Calendar: "cn_future", TradingDay: 20240103})
		if _, err := a.target("a", inst, 15, "3530"); err != nil {
			t.Fatal(err)
		}
		a.view(func(b *ledger.Book) {
			if p := b.Position(inst.ID); p.Long.Today != 5 || p.Long.Yesterday != 10 || !p.Long.Cost.Equal(bd("528500")) {
				t.Fatalf("buckets %+v", p.Long)
			}
		})
		orders, err = a.target("a", inst, 3, "3540")
		if err != nil || len(orders) != 2 || orders[0].Offset != rule.OffsetCloseYesterday || orders[0].Steps != 10 || orders[1].Offset != rule.OffsetCloseToday || orders[1].Steps != 2 {
			t.Fatalf("split reduction %+v %v", orders, err)
		}
		a.view(func(b *ledger.Book) {
			if p := b.Position(inst.ID); p.Long.Today != 3 || p.Long.Yesterday != 0 {
				t.Fatalf("buckets after split close %+v", p.Long)
			}
		})
		// average basis 528,500 / 15: 12 lots realise 1,666.67 + 333.34; fees 17.65 open, 35.4 and 7.08 close
		a.settled("1003904.88")
		totals, _ := a.borrow.StrategyTotals(ctx, "a")
		wantDec(t, "strategy fees", totals.Fees, "95.13")
	})
}

// The stored Book survives closing and reopening the SQLite store; rule sets are re-bound by identity and a
// rule-derived descriptor without its rules is refused.
func TestStoreBookPersistsAndRebinds(t *testing.T) {
	inst := aShare(t)
	key := ledger.AccountKey{VenueSessionIdentity: "paper", Account: "cn", SettlementDomain: "CNY"}
	path := filepath.Join(t.TempDir(), "execution.db")
	store, err := storepkg.OpenStore(path, key)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := store.BindInstruments(inst); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyCashEvent(ctx, ledger.CashEvent{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: bd("5000"), Postings: []ledger.CashPosting{{Amount: bd("5000")}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyBookEvent(ctx, ledger.BookEvent{ID: "roll", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240102}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyExternalPosition(ctx, storepkg.ExternalPositionEvent{ID: "ext", Kind: ledger.ExternalCashChange, Instrument: storepkg.StripRules(inst), Side: ledger.Buy, Steps: 200, Price: bd("10"), AtMS: 5}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storepkg.OpenStore(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.BookView(ctx, func(*ledger.Book) error { return nil }); !errors.Is(err, ledger.ErrRulesUnbound) {
		t.Fatalf("held rule-derived instrument without its rules: %v", err)
	}
	decoded := storepkg.StripRules(inst)
	if err := store.BindInstruments(decoded); !errors.Is(err, ledger.ErrRulesUnbound) {
		t.Fatalf("binding a descriptor that lost its rules: %v", err)
	}
	if err := store.BindInstruments(inst); err != nil {
		t.Fatal(err)
	}
	if err := store.BookView(ctx, func(b *ledger.Book) error {
		p := b.Position(inst.ID)
		if p.Long.Total() != 200 || p.Long.Today != 200 || !p.Long.Cost.Equal(bd("2000")) || b.TradingDay("cn_stock") != 20240102 {
			return fmt.Errorf("restored position %+v day %d", p.Long, b.TradingDay("cn_stock"))
		}
		if !b.Cash("CNY").Available.Equal(bd("3000")) {
			return fmt.Errorf("restored cash %s", b.Cash("CNY").Available)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
