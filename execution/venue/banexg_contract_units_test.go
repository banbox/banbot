package venue

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
)

// contractVenue serves the recorded public market metadata of testdata/contract_units and whatever synthetic
// private replies a test adds, and lets nothing leave the machine.
type contractVenue struct {
	exchange banexg.Venue
	replies  map[string]string // path suffix -> body
	sent     []string          // bodies of the POST requests
}

type loopbackOnly struct{ t *testing.T }

func (l loopbackOnly) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Hostname() != "127.0.0.1" {
		l.t.Errorf("request left the machine: %s", r.URL)
		return nil, http.ErrServerClosed
	}
	return http.DefaultTransport.RoundTrip(r)
}

func newContractVenue(t *testing.T, name, marketType string, fixtures map[string]string) *contractVenue {
	t.Helper()
	v := &contractVenue{replies: map[string]string{}}
	for path, file := range fixtures {
		body, err := os.ReadFile(filepath.Join("testdata", "contract_units", file))
		if err != nil {
			t.Fatal(err)
		}
		v.replies[path] = string(body)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			v.sent = append(v.sent, string(body))
		}
		for suffix, reply := range v.replies {
			method, path, ok := strings.Cut(suffix, " ")
			if !ok {
				method, path = http.MethodGet, suffix
			}
			if r.Method == method && strings.HasSuffix(r.URL.Path, path) {
				_, _ = w.Write([]byte(reply))
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	exchange, err := bex.New(name, map[string]any{banexg.OptMarketType: marketType, banexg.OptContractType: banexg.MarketSwap,
		banexg.OptCareMarkets: []string{marketType}, banexg.OptApiKey: "fake", banexg.OptApiSecret: "fake", banexg.OptPassword: "fake",
		banexg.OptProxy: "no"})
	if err != nil {
		t.Fatal(err)
	}
	// every host of the adapter points at the stub; reflection, so that no adapter type is asserted
	base := reflect.ValueOf(exchange).Elem().FieldByName("Exchange").Elem()
	for _, set := range []string{"Prod", "Test"} {
		hosts := base.FieldByName("Hosts").Elem().FieldByName(set).Interface().(map[string]string)
		for key := range hosts {
			hosts[key] = server.URL
		}
	}
	base.FieldByName("HttpClient").Interface().(*http.Client).Transport = loopbackOnly{t}
	if _, err := exchange.LoadMarkets(true, nil); err != nil {
		t.Fatal(name, err)
	}
	v.exchange = exchange
	return v
}

func (v *contractVenue) market(t *testing.T, symbol string) *banexg.Market {
	t.Helper()
	m, err := v.exchange.GetMarket(symbol)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

var contractVenueFixtures = map[string]map[string]string{
	"okx":    {"public/instruments": "okx_instruments_swap.json"},
	"gate":   {"futures/usdt/contracts": "gate_usdt_contracts.json"},
	"kucoin": {"contracts/active": "kucoin_contracts.json"},
	"htx":    {"swap_contract_info": "htx_linear_contracts.json"},
	"mexc":   {"contract/detail": "mexc_contracts.json"},
}

// The banexg unit guard: what one quantity unit of each market is in banexg's own metadata. Every ledger figure
// depends on it. A linear crypto contract states quantities in base units (the step is one venue contract times
// the contract size), an inverse contract in venue contracts of ContractSize quote units.
func TestBanexgContractQuantityUnits(t *testing.T) {
	cases := []struct {
		venue, marketType, symbol string
		contractSize, step        float64 // venue contract size, banexg amount step
		fixtures                  map[string]string
	}{
		{"okx", banexg.MarketLinear, "BTC/USDT:USDT", 0.01, 0.0001, contractVenueFixtures["okx"]},     // lotSz 0.01 contracts x ctVal 0.01
		{"okx", banexg.MarketLinear, "DOGE/USDT:USDT", 1000, 10, contractVenueFixtures["okx"]},        // 0.01 contracts x 1000
		{"gate", banexg.MarketLinear, "BTC/USDT:USDT", 0.0001, 0.0001, contractVenueFixtures["gate"]}, // 1 contract x quanto_multiplier
		{"kucoin", banexg.MarketLinear, "BTC/USDT:USDT", 0.001, 0.001, contractVenueFixtures["kucoin"]},
		{"htx", banexg.MarketLinear, "BTC/USDT:USDT", 0.001, 0.001, contractVenueFixtures["htx"]},
		{"mexc", banexg.MarketLinear, "BTC/USDT:USDT", 0.0001, 0.0001, contractVenueFixtures["mexc"]},
		{"binance", banexg.MarketLinear, "BTC/USDT:USDT", 1, 0.001, map[string]string{"exchangeInfo": "binance_fapi_exchangeInfo.json"}},
		{"okx", banexg.MarketInverse, "BTC/USD:BTC", 100, 0.1, contractVenueFixtures["okx"]}, // contracts of 100 USD
		{"binance", banexg.MarketInverse, "BTC/USD:BTC", 100, 1, map[string]string{"exchangeInfo": "binance_dapi_exchangeInfo.json"}},
	}
	for _, c := range cases {
		venue := newContractVenue(t, c.venue, c.marketType, c.fixtures)
		symbol := venue.symbolOf(c.symbol)
		m := venue.market(t, symbol)
		if m.ContractSize != c.contractSize || m.Precision.Amount != c.step || m.Inverse != (c.marketType == banexg.MarketInverse) {
			t.Errorf("%s %s: banexg changed the quantity unit: contract size %v (want %v), amount step %v (want %v), inverse %v",
				c.venue, symbol, m.ContractSize, c.contractSize, m.Precision.Amount, c.step, m.Inverse)
		}
	}
}

// contractFill is one venue order of exactly 0.05 BTC (linear) or 3000 USD (inverse, 0.05 BTC at 60000), filled
// at 60000, with the private answer spelled in the venue's own documented units. Its hand calculation:
//
//	linear:  quantity 0.05 BTC, notional 0.05 x 60000 = 3000 USDT, margin at 10x = 300 USDT,
//	         long PnL at 66000 = 0.05 x (66000-60000) = 300 USDT
//	inverse: quantity 3000 USD of face value, notional 3000 / 60000 = 0.05 BTC, margin at 10x = 0.005 BTC,
//	         long PnL at 66000 = 3000 x (1/60000 - 1/66000) = 0.00454545 BTC
type contractFill struct {
	name, venue, marketType, symbol, marketID, settle string
	amount                                            float64 // banexg amount sent and answered
	wireSize                                          string  // the quantity field banexg puts on the wire
	answer                                            func(clientID string) (path, body string)
}

var contractFills = []contractFill{
	{name: "binance linear (control, size 1)", venue: "binance", marketType: banexg.MarketLinear, symbol: "BTC/USDT:USDT", settle: "USDT",
		amount: 0.05, wireSize: "quantity=0.05&", answer: func(c string) (string, string) {
			return "order", `{"orderId":1,"symbol":"BTCUSDT","status":"FILLED","clientOrderId":"` + c + `","price":"0","avgPrice":"60000","origQty":"0.05","executedQty":"0.05","cumQuote":"3000","type":"MARKET","side":"BUY","positionSide":"BOTH","updateTime":12}`
		}},
	{name: "okx linear (ctVal 0.01)", venue: "okx", marketType: banexg.MarketLinear, symbol: "BTC/USDT:USDT", settle: "USDT",
		amount: 0.05, wireSize: `"sz":"5"`, answer: func(c string) (string, string) {
			return "trade/order", `{"code":"0","msg":"","data":[{"instType":"SWAP","instId":"BTC-USDT-SWAP","ordId":"1","clOrdId":"` + c + `","sz":"5","accFillSz":"5","avgPx":"60000","state":"filled","side":"buy","posSide":"net","ordType":"market","fee":"-1.5","feeCcy":"USDT","cTime":"11","uTime":"12"}]}`
		}},
	{name: "gate linear (quanto_multiplier 0.0001)", venue: "gate", marketType: banexg.MarketLinear, symbol: "BTC/USDT:USDT", settle: "USDT",
		amount: 0.05, wireSize: `"size":500`, answer: func(c string) (string, string) {
			return "futures/usdt/orders/1", `{"id":1,"contract":"BTC_USDT","size":500,"left":0,"fill_price":"60000","price":"0","tif":"ioc","status":"finished","finish_as":"filled","text":"` + c + `","create_time":11,"finish_time":12}`
		}},
	{name: "kucoin linear (multiplier 0.001)", venue: "kucoin", marketType: banexg.MarketLinear, symbol: "BTC/USDT:USDT", settle: "USDT",
		amount: 0.05, wireSize: `"size":50`, answer: func(c string) (string, string) {
			return "api/v1/orders/1", `{"code":"200000","data":{"id":"1","symbol":"XBTUSDTM","type":"market","side":"buy","size":50,"filledSize":50,"avgDealPrice":"60000","status":"done","isActive":false,"clientOid":"` + c + `","createdAt":11,"updatedAt":12}}`
		}},
	{name: "htx linear (contract_size 0.001)", venue: "htx", marketType: banexg.MarketLinear, symbol: "BTC/USDT:USDT", settle: "USDT",
		amount: 0.05, wireSize: `"volume":"50"`, answer: func(c string) (string, string) {
			return "v5/trade/order", `{"code":200,"data":{"order_id":"1","client_order_id":"` + c + `","contract_code":"BTC-USDT","side":"buy","position_side":"both","type":"market","volume":"50","trade_volume":"50","trade_avg_price":"60000","trade_turnover":"3000","fee":"-1.5","fee_currency":"USDT","state":"filled","created_time":"11","updated_time":"12"}}`
		}},
	{name: "mexc linear (contractSize 0.0001)", venue: "mexc", marketType: banexg.MarketLinear, symbol: "BTC/USDT:USDT", settle: "USDT",
		amount: 0.05, wireSize: `"vol":500`, answer: func(c string) (string, string) {
			return "private/order/get/1", `{"success":true,"code":0,"data":{"orderId":"1","symbol":"BTC_USDT","vol":500,"dealVol":500,"dealAvgPrice":60000,"state":3,"side":1,"orderType":5,"positionMode":2,"takerFee":1.5,"feeCurrency":"USDT","externalOid":"` + c + `","createTime":11,"updateTime":12}}`
		}},
	{name: "okx inverse (ctVal 100 USD)", venue: "okx", marketType: banexg.MarketInverse, symbol: "BTC/USD:BTC", settle: "BTC",
		amount: 30, wireSize: `"sz":"30"`, answer: func(c string) (string, string) {
			return "trade/order", `{"code":"0","msg":"","data":[{"instType":"SWAP","instId":"BTC-USD-SWAP","ordId":"1","clOrdId":"` + c + `","sz":"30","accFillSz":"30","avgPx":"60000","state":"filled","side":"buy","posSide":"net","ordType":"market","fee":"-0.000025","feeCcy":"BTC","cTime":"11","uTime":"12"}]}`
		}},
	{name: "binance inverse (contractSize 100 USD)", venue: "binance", marketType: banexg.MarketInverse, symbol: "BTC/USD:BTC", settle: "BTC",
		amount: 30, wireSize: "quantity=30&", answer: func(c string) (string, string) {
			return "order", `{"orderId":1,"symbol":"BTCUSD_PERP","pair":"BTCUSD","status":"FILLED","clientOrderId":"` + c + `","price":"0","avgPrice":"60000","origQty":"30","executedQty":"30","cumBase":"0.05","type":"MARKET","side":"BUY","positionSide":"BOTH","updateTime":12}`
		}},
}

// Every quantity, notional, margin and PnL figure the ledger books from banexg's own parse of a venue fill equals
// the hand calculation above, and the order banexg sends for those steps is the venue quantity.
func TestBanexgContractFillsAreBookedInVenueValue(t *testing.T) {
	for _, c := range contractFills {
		t.Run(c.name, func(t *testing.T) {
			fixtures := contractVenueFixtures[c.venue]
			if c.venue == "binance" {
				file := "binance_fapi_exchangeInfo.json"
				if c.marketType == banexg.MarketInverse {
					file = "binance_dapi_exchangeInfo.json"
				}
				fixtures = map[string]string{"exchangeInfo": file}
			}
			v := newContractVenue(t, c.venue, c.marketType, fixtures)
			symbol := v.symbolOf(c.symbol)
			market := v.market(t, symbol)
			currency := &banexg.Currency{Code: c.settle, Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}
			instrument, err := InstrumentFromBanexgMarket("BTC", market, currency, BanexgRules{Venue: c.venue, Resolve: cryptoRules})
			if err != nil {
				t.Fatal(err)
			}
			steps, err := quantitySteps(c.amount, instrument)
			if err != nil {
				t.Fatal(err)
			}

			// what banbot sends for these steps reaches the wire as the venue's own quantity
			v.replies["POST "] = `{}`
			trader := v.exchange.(banexg.OrderTrader)
			amount, _ := floatBoundary(dnum.NewFromInt(steps).Mul(instrument.QuantityStep))
			_, sendErr := trader.CreateOrder(symbol, banexg.OdTypeMarket, banexg.OdSideBuy, amount, 0, map[string]any{banexg.ParamClientOrderId: "7"})
			if wire := strings.Join(v.sent, " ") + "&"; !strings.Contains(wire, c.wireSize) {
				t.Errorf("order of %v banexg units does not carry %s: %s %v", amount, c.wireSize, wire, sendErr)
			}

			key := ledger.AccountKey{VenueSessionIdentity: "paper", Account: "units", SettlementDomain: c.settle}
			s, err := storepkg.NewMemoryStore(key)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			order := ledger.OrderIntent{ID: "o", PlanID: "p", Instrument: instrument, Side: ledger.Buy, Steps: steps,
				Observation: ledger.ExecutionObservation{Price: intentPrice("60000"), AtMS: 10, ValidUntilMS: 1000, Bar: 5},
				Allocations: []ledger.FillAllocation{{ID: "a", IntentID: "i", Strategy: "s", Lot: "l", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: steps}}}
			plan := ledger.Plan{ID: "p", Sequence: 1, DecisionMS: 10, ExpiresMS: 1000, Intents: []ledger.EligibleIntent{{ID: "i", Account: key, Strategy: "s", Lot: "l", Instrument: "BTC", Kind: ledger.EntryIntent, Side: ledger.Buy, QuantitySteps: steps, State: ledger.Eligible, Conditions: ledger.IntentConditions{CreatedBar: 5}}}}
			ctx := context.Background()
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
			if err := (&account.OwnerExecutor{Store: s, Handle: handle, Token: handle.Token(), Adapter: acknowledge}).Send("o", 11); err != nil {
				t.Fatal(err)
			}
			stored, err := s.Order(ctx, "o")
			if err != nil {
				t.Fatal(err)
			}

			path, body := c.answer(stored.ClientID)
			v.replies[path] = body
			raw, fetchErr := v.exchange.(banexg.OrderFetcher).FetchOrder(symbol, "1", map[string]any{banexg.ParamClientOrderId: stored.ClientID})
			if fetchErr != nil {
				t.Fatal(fetchErr)
			}
			if raw.Fee == nil { // gate and kucoin state fees on trades only
				raw.Fee = &banexg.Fee{Currency: c.settle, Cost: 0.000025}
			}
			adapter := &BanexgAdapter{byID: map[string]BanexgInstrument{"BTC": {Symbol: symbol, Instrument: instrument}}}
			result, err := adapter.orderSnapshot(context.Background(), raw, stored)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.ApplyFill(ctx, result.Receipt.Fills[0]); err != nil {
				t.Fatal(err)
			}
			snapshot, err := s.Snapshot(ctx)
			if err != nil || len(snapshot.Lots) != 1 {
				t.Fatal(snapshot.Lots, err)
			}
			lot := snapshot.Lots[0]
			quantity, notional, margin, pnl := "0.05", "3000", "300", "300"
			if c.marketType == banexg.MarketInverse {
				quantity, notional, margin, pnl = "3000", "0.05", "0.005", "0.00454545"
			}
			entry, exit := intentPrice("60000"), intentPrice("66000")
			check := func(name string, got dnum.Dec, want string) {
				if !got.Equal(intentPrice(want)) {
					t.Errorf("%s: booked %s, hand calculation %s", name, got, want)
				}
			}
			check("quantity", dnum.NewFromInt(lot.SignedSteps).Mul(instrument.QuantityStep).Mul(instrument.ContractSize), quantity)
			check("cost basis", lot.CostBasis, notional)
			check("notional", instrument.Notional(lot.SignedSteps, entry), notional)
			check("margin", instrument.Collateral(lot.SignedSteps, entry, intentPrice("0.1")), margin)
			check("pnl", instrument.Pnl(true, lot.CostBasis, instrument.Notional(lot.SignedSteps, exit)).Round(8), pnl)
			check("fill price", result.Receipt.Fills[0].Price, "60000")
		})
	}
}

// symbolOf finds a market by unified symbol; banexg v1.0.1 spells OKX derivative symbols without the base code.
func (v *contractVenue) symbolOf(symbol string) string {
	markets := v.exchange.GetCurMarkets()
	if markets[symbol] != nil {
		return symbol
	}
	ids := map[string]string{"BTC/USDT:USDT": "BTC-USDT-SWAP", "DOGE/USDT:USDT": "DOGE-USDT-SWAP", "BTC/USD:BTC": "BTC-USD-SWAP"}
	for s, m := range markets {
		if m.ID == ids[symbol] {
			return s
		}
	}
	return symbol
}

func cryptoRules(spec *rule.Spec) (*rule.RuleSet, error) {
	resolver, err := profile.NewResolver()
	if err != nil {
		return nil, err
	}
	return resolver.Resolve("crypto", spec)
}

// A ledger that booked a linear contract with the venue contract size as multiplier is refused, whether the
// position is still open or flat; one written with multiplier 1, and an inverse ledger, are not.
func TestLedgerBookedUnderTheOldContractUnitsIsRefused(t *testing.T) {
	v := newContractVenue(t, "okx", banexg.MarketLinear, contractVenueFixtures["okx"])
	market := v.market(t, v.symbolOf("BTC/USDT:USDT"))
	currency := &banexg.Currency{Code: "USDT", Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}
	derive := func(path string) (ledger.Instrument, error) {
		scales, err := storepkg.ReadMoneyScales(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		return InstrumentFromBanexgMarket("BTC", market, currency, BanexgRules{Venue: "okx", Resolve: cryptoRules, Scales: scales})
	}
	current, err := derive("")
	if err != nil || !current.ContractSize.Equal(dnum.NewFromInt(1)) {
		t.Fatal(current.ContractSize, err)
	}
	for _, c := range []struct {
		name, size string
		refused    bool
	}{{"old convention", "0.01", true}, {"current", "1", false}} {
		for _, held := range []string{"open", "flat"} {
			t.Run(c.name+" "+held, func(t *testing.T) {
				key := ledger.AccountKey{VenueSessionIdentity: "paper", Account: "units", SettlementDomain: "USDT"}
				path := filepath.Join(t.TempDir(), "ledger.db")
				s, err := storepkg.OpenStore(path, key)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				written := current
				written.ContractSize = intentPrice(c.size)
				position := ledger.VirtualLot{ID: "BTC", Instrument: written}
				if held == "open" {
					position.SignedSteps, position.CostBasis = 100, intentPrice("6")
				}
				ctx := context.Background()
				if err := s.Commit(ctx, func(tx *storepkg.StoreTxn) error { return s.WriteActual(tx, position) }); err != nil {
					t.Fatal(err)
				}
				_, err = derive(path)
				if c.refused != (err != nil) || c.refused && !strings.Contains(err.Error(), "contract size 0.01") {
					t.Fatal("refused", err)
				}
				if c.refused {
					// why flat counts too: the stored row pins the descriptor, so the first fill could not be booked
					if err := s.Commit(ctx, func(tx *storepkg.StoreTxn) error {
						_, err := s.ActualPosition(tx, current)
						return err
					}); err == nil {
						t.Fatal("a flat position row no longer pins its descriptor")
					}
				}
			})
		}
	}
}
