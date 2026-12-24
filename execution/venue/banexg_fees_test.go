package venue

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
)

// Gate and KuCoin futures order answers carry no fee; it is stated on the fills only (payloads as documented:
// GET /futures/{settle}/my_trades_timerange and GET /api/v1/fills). The order is finalised at once and the fee
// is booked when the fills can be read, also after they failed to be and after a restart of the adapter.
func TestFuturesFeeIsCompletedFromFills(t *testing.T) {
	cases := []struct {
		name, venue, path, fills string
	}{
		{"gate", "gate", "futures/usdt/my_trades_timerange",
			`[{"trade_id":"71","create_time":1700000000.1,"contract":"BTC_USDT","order_id":"1","size":"200","price":"60000","text":"x","fee":"0.6","point_fee":"0","role":"taker"},` +
				`{"trade_id":"72","create_time":1700000000.2,"contract":"BTC_USDT","order_id":"1","size":"300","price":"60000","text":"x","fee":"0.9","point_fee":"0","role":"taker"},` +
				`{"trade_id":"73","create_time":1700000000.3,"contract":"BTC_USDT","order_id":"9","size":"1","price":"60000","fee":"7","role":"taker"}]`},
		{"kucoin", "kucoin", "api/v1/fills",
			`{"code":"200000","data":{"currentPage":1,"pageSize":50,"totalNum":2,"totalPage":1,"items":[` +
				`{"symbol":"XBTUSDTM","tradeId":"71","orderId":"1","side":"buy","liquidity":"taker","price":"60000","size":20,"fee":"0.6","feeCurrency":"USDT","orderType":"market","tradeTime":1700000000100000000,"createdAt":1700000000100},` +
				`{"symbol":"XBTUSDTM","tradeId":"72","orderId":"1","side":"buy","liquidity":"taker","price":"60000","size":30,"fee":"0.9","feeCurrency":"USDT","orderType":"market","tradeTime":1700000000200000000,"createdAt":1700000000200}]}}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var fill contractFill
			for _, f := range contractFills {
				if f.venue == c.venue {
					fill = f
				}
			}
			v := newContractVenue(t, c.venue, fill.marketType, contractVenueFixtures[c.venue])
			symbol := v.symbolOf(fill.symbol)
			instrument, err := InstrumentFromBanexgMarket("BTC", v.market(t, symbol), &banexg.Currency{Code: fill.settle, Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}, BanexgRules{Venue: c.venue, Resolve: cryptoRules})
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
			path, body := fill.answer(stored.ClientID)
			// placed at 1700000000 (the fixtures of the unit test use a toy time)
			v.replies[path] = strings.NewReplacer(`"create_time":11,"finish_time":12`, `"create_time":1700000000,"finish_time":1700000001`,
				`"createdAt":11,"updatedAt":12`, `"createdAt":1700000000000,"updatedAt":1700000001000`).Replace(body)

			newAdapter := func() *BanexgAdapter {
				a := &BanexgAdapter{exchange: v.exchange, byID: map[string]BanexgInstrument{"BTC": {Symbol: symbol, Instrument: instrument}},
					config: BanexgAdapterConfig{Account: key, Transport: directTransport{}}}
				a.store.Store(s)
				return a
			}
			adapter := newAdapter()
			// the fills cannot be read yet
			result, err := adapter.Query(ctx, stored.ClientID, "1")
			if err != nil {
				t.Fatalf("an order without a fee must be final all the same: %v", err)
			}
			if _, err := s.ApplyFill(ctx, result.Receipt.Fills[0]); err != nil {
				t.Fatal(err)
			}
			check := func(state ledger.RealOrderState, fee string) {
				t.Helper()
				got, err := s.Order(ctx, "o")
				if err != nil {
					t.Fatal(err)
				}
				if got.State != state || !got.ReportedFee.Equal(intentPrice(fee)) {
					t.Fatalf("order %s with fee %s, want %s with %s", got.State, got.ReportedFee, state, fee)
				}
			}
			check(ledger.OrderFilled, "0")
			if reports, err := adapter.CompleteFees(ctx); err == nil || len(reports) != 0 {
				t.Fatal("an unreadable fill list was taken as final", reports, err)
			}
			check(ledger.OrderFilled, "0")

			v.replies[c.path] = c.fills
			adapter = newAdapter() // the list survives the process
			reports, err := adapter.CompleteFees(ctx)
			if err != nil || len(reports) != 1 {
				t.Fatal(reports, err)
			}
			if _, err := s.ApplyFill(ctx, reports[0]); err != nil {
				t.Fatal(err)
			}
			check(ledger.OrderFilled, "1.5")
			// confirmed on the next pass and dropped
			for i := range 2 {
				if reports, err := adapter.CompleteFees(ctx); err != nil || len(reports) != 0 {
					t.Fatal(strconv.Itoa(i), reports, err)
				}
			}
			if list, err := adapter.pendingFees(ctx); err != nil || len(list) != 0 {
				t.Fatal(list, err)
			}
			snapshot, err := s.Snapshot(ctx)
			if err != nil || len(snapshot.Lots) != 1 || !snapshot.Lots[0].Fees.Equal(intentPrice("1.5")) {
				t.Fatal(snapshot.Lots, err)
			}
		})
	}
}

type directTransport struct{}

func (directTransport) Verify(context.Context, banexg.Venue, ledger.AccountKey) (BanexgExecutionProof, error) {
	return BanexgExecutionProof{}, nil
}

func (directTransport) Invoke(_ context.Context, call func() error) error { return call() }
