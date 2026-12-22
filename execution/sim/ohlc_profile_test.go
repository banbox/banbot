package sim

import (
	"math"
	"testing"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestOHLCProfilePendingOrderAfterBarGap(t *testing.T) {
	const orderAt int64 = 1681948800000
	bar := &orm.SeriesOHLCV{Time: 1682179200000, Open: 0.06545, High: 0.06612, Low: 0.06545, Close: 0.0661}
	profile := OHLCProfile{}
	for _, test := range []struct {
		name  string
		order OHLCOrder
	}{
		{"market", OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, CreateAt: orderAt}},
		{"marketable limit", OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Price: 0.066, CreateAt: orderAt}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fill, matched := profile.MatchPending(bar, test.order, 8*3600, 15)
			if !matched || fill.TimeMS != bar.Time || fill.Rate != 0 || fill.Price != bar.Open {
				t.Fatalf("match=%v fill=%+v, want opening price %g at %d", matched, fill, bar.Open, bar.Time)
			}
		})
	}
}

func TestOHLCProfileStopAndProtectionFixedFacts(t *testing.T) {
	const startMS = int64(1_700_000_040_000)
	bar := &orm.SeriesOHLCV{Time: startMS, Open: 100, High: 110, Low: 90, Close: 105}
	legacy := OHLCProfile{LegacyIntrabar: true}
	for _, test := range []struct {
		name             string
		profile          OHLCProfile
		order            OHLCOrder
		matched, cleared bool
		price            float64
		offset           int64
	}{
		{"stop long", legacy, OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, Stop: 105, CreateAt: startMS}, true, true, 105, 42_000},
		{"stop short", legacy, OHLCOrder{OrderType: banexg.OdTypeMarket, Short: true, Enter: true, Stop: 95, CreateAt: startMS}, true, true, 95, 8_000},
		{"legacy gap stop", legacy, OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, Stop: 85, CreateAt: startMS}, true, true, 85, 0},
		{"current gap stop", OHLCProfile{}, OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, Stop: 85, CreateAt: startMS}, false, false, 0, 0},
		{"unreached stop", legacy, OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, Stop: 115, CreateAt: startMS}, false, false, 0, 0},
		{"triggered long stop limit", legacy, OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Stop: 105, Price: 95, CreateAt: startMS}, true, true, 95, 25_000},
		{"stop clears while limit pending", legacy, OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Stop: 105, Price: 85, CreateAt: startMS}, false, true, 85, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			fill, matched := test.profile.MatchPending(bar, test.order, 60, 15)
			if matched != test.matched || fill.StopTriggered != test.cleared || matched && (fill.Price != test.price || fill.TimeMS != bar.Time+test.offset) {
				t.Fatalf("matched=%v fill=%+v", matched, fill)
			}
		})
	}
	for _, test := range []struct {
		name                string
		short               bool
		sl, tp              *OHLCProtection
		ready, hitSL, hitTP bool
		price               float64
		offset              int64
		orderType           string
	}{
		{"dual hit favors SL", false, &OHLCProtection{Price: 95}, &OHLCProtection{Price: 105}, true, true, true, 95, 8_572, banexg.OdTypeMarket},
		{"TP only", false, nil, &OHLCProtection{Price: 105}, true, false, true, 105, 42_858, banexg.OdTypeMarket},
		{"short SL", true, &OHLCProtection{Price: 105}, nil, true, true, false, 105, 42_858, banexg.OdTypeMarket},
		{"short TP", true, nil, &OHLCProtection{Price: 95}, true, false, true, 95, 8_572, banexg.OdTypeMarket},
		{"SL limit", false, &OHLCProtection{Price: 95, Limit: 100}, nil, true, true, false, 100, 34_286, banexg.OdTypeLimit},
		{"TP limit override", false, nil, &OHLCProtection{Price: 105, Limit: 100}, true, false, true, 100, 34_286, banexg.OdTypeLimit},
		{"SL blocked despite TP", false, &OHLCProtection{Price: 95, Limit: 115}, &OHLCProtection{Price: 105}, false, true, true, 0, 0, ""},
		{"sticky SL gap", false, &OHLCProtection{Price: 85, Hit: true}, nil, true, true, false, 100, 0, banexg.OdTypeMarket},
		{"unhit protection", false, &OHLCProtection{Price: 85}, &OHLCProtection{Price: 115}, false, false, false, 0, 0, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			fill := legacy.MatchProtection(bar, test.short, test.sl, test.tp, 0, 60, startMS+60_000)
			if fill.Ready != test.ready || fill.HitSL != test.hitSL || fill.HitTP != test.hitTP || fill.Ready && (math.Abs(fill.Price-test.price) > 1e-12 || fill.TimeMS != bar.Time+test.offset || fill.OrderType != test.orderType) {
				t.Fatalf("protection fill=%+v", fill)
			}
		})
	}
}

type ohlcSDKExchange struct {
	banexg.Venue
	market    *banexg.Market
	orderType *string
	feeErr    *errs.Error
}

func (e *ohlcSDKExchange) GetMarket(string) (*banexg.Market, *errs.Error) { return e.market, nil }
func (e *ohlcSDKExchange) PrecPrice(market *banexg.Market, price float64) (float64, *errs.Error) {
	if market != e.market {
		panic("market identity changed")
	}
	return math.Round(price*100) / 100, nil
}
func (e *ohlcSDKExchange) PrecAmount(market *banexg.Market, amount float64) (float64, *errs.Error) {
	if market != e.market {
		panic("market identity changed")
	}
	return math.Floor(amount*10) / 10, nil
}
func (e *ohlcSDKExchange) CalculateFee(symbol, orderType, side string, amount, price float64, maker bool, _ map[string]interface{}) (*banexg.Fee, *errs.Error) {
	if e.orderType != nil && *e.orderType != orderType {
		panic("type must normalize before SDK callback")
	}
	if symbol != e.market.Symbol || side != banexg.OdSideBuy {
		panic("SDK order identity changed")
	}
	rate := .002
	if maker {
		rate = .001
	}
	return &banexg.Fee{Currency: "USD", Cost: amount * price * rate, QuoteCost: amount * price * rate}, e.feeErr
}

func TestOHLCProfilePreservesSDKMarketsPrecisionAndFees(t *testing.T) {
	for _, market := range []*banexg.Market{
		{Symbol: "COIN/USD", Spot: true},
		{Symbol: "COIN/USD:COIN", Contract: true, Inverse: true, Swap: true},
		{Symbol: "COIN/USD:USD", Contract: true, Linear: true, Future: true},
	} {
		t.Run(market.Symbol, func(t *testing.T) {
			exchange := &ohlcSDKExchange{market: market}
			gotMarket, price, err := OHLCEntryPrice(exchange, market.Symbol, 91.257)
			if err != nil || gotMarket != market || price != 91.26 {
				t.Fatalf("price=%g err=%v", price, err)
			}
			raw, amount, err := OHLCEntryAmount(exchange, market, 200, price)
			if err != nil || raw != 200/91.26 || amount != 2.1 {
				t.Fatalf("quantity raw=%g amount=%g err=%v", raw, amount, err)
			}
			for _, orderType := range []string{banexg.OdTypeLimit, banexg.OdTypeMarket, "stop_limit"} {
				exchange.orderType = &orderType
				fee, err := exgvenue.OrderFee(exchange, market.Symbol, &orderType, banexg.OdSideBuy, amount, price)
				rate := .002
				if orderType != banexg.OdTypeMarket {
					rate = .001
				}
				if err != nil || fee.Currency != "USD" || fee.Cost != amount*price*rate || fee.QuoteCost != fee.Cost {
					t.Fatalf("fee=%+v err=%v", fee, err)
				}
			}
			orderType := banexg.OdTypeLimit
			exchange.orderType = &orderType
			exchange.feeErr = errs.NewMsg(errs.CodeRunTime, "venue fee failure")
			_, err = exgvenue.OrderFee(exchange, market.Symbol, &orderType, banexg.OdSideBuy, amount, price)
			if err != exchange.feeErr || orderType != core.OdTypeLimitMaker {
				t.Fatalf("fee failure lost normalization: type=%s err=%v", orderType, err)
			}
		})
	}
}

func TestOHLCProfileSlippage053(t *testing.T) {
	const startMS = int64(1_700_000_040_000)
	approx := func(a, b float64) bool { return math.Abs(a-b) < 1e-9 }
	p0 := OHLCProfile{LegacyIntrabar: true}
	p := OHLCProfile{LegacyIntrabar: true, SlippageBps: 10}
	bar := &orm.SeriesOHLCV{Time: startMS, Open: 100, High: 110, Low: 90, Close: 105}
	// market buy/sell: adverse by 10bp from the unslipped fill, limit orders untouched
	for _, buy := range []bool{true, false} {
		o := OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: buy, Enter: buy, CreateAt: startMS}
		base, _ := p0.MatchPending(bar, o, 60, 15)
		got, _ := p.MatchPending(bar, o, 60, 15)
		want := base.Price * (1 - 0.001)
		if buy {
			want = base.Price * (1 + 0.001)
		}
		if !approx(got.Price, want) {
			t.Fatalf("market buy=%v got %v want %v", buy, got.Price, want)
		}
	}
	lim := OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 95, CreateAt: startMS}
	b0, _ := p0.MatchPending(bar, lim, 60, 15)
	b1, _ := p.MatchPending(bar, lim, 60, 15)
	if b0.Price != b1.Price {
		t.Fatalf("limit fill must not slip: %v vs %v", b0.Price, b1.Price)
	}
	// stop-loss of a long: trigger 95 inside the bar -> 95 slipped down; gap open below trigger -> open slipped
	f := p.MatchProtection(bar, false, &OHLCProtection{Price: 95}, nil, 0, 60, startMS+60000)
	if !f.Ready || !approx(f.Price, 95*(1-0.001)) {
		t.Fatalf("sl price %v ready %v", f.Price, f.Ready)
	}
	gap := &orm.SeriesOHLCV{Time: startMS, Open: 80, High: 82, Low: 70, Close: 75}
	f = p.MatchProtection(gap, false, &OHLCProtection{Price: 95}, nil, 0, 60, startMS+60000)
	if !approx(f.Price, 80*(1-0.001)) {
		t.Fatalf("gap sl must fill at open (slipped), got %v", f.Price)
	}
	// short stop-loss: buys, gap up
	up := &orm.SeriesOHLCV{Time: startMS, Open: 120, High: 125, Low: 118, Close: 121}
	f = p.MatchProtection(up, true, &OHLCProtection{Price: 105}, nil, 0, 60, startMS+60000)
	if !approx(f.Price, 120*(1+0.001)) {
		t.Fatalf("short gap sl got %v", f.Price)
	}
	// off: unchanged
	f0 := p0.MatchProtection(bar, false, &OHLCProtection{Price: 95}, nil, 0, 60, startMS+60000)
	if f0.Price == f.Price {
		t.Fatal("sanity")
	}
}

// Whatever the shape of the bar, the synthetic path never leaves [Low, High] and the remaining range around it is
// ordered, for the pre-move leg of both candle directions.
func TestPriceRangeStaysInsideBar(t *testing.T) {
	rnd := uint64(88172645463325252)
	next := func() float64 {
		rnd ^= rnd << 13
		rnd ^= rnd >> 7
		rnd ^= rnd << 17
		return float64(rnd>>11) / float64(1<<53)
	}
	for _, legacy := range []bool{false, true} {
		p := OHLCProfile{LegacyIntrabar: legacy}
		for i := 0; i < 20000; i++ {
			lo := 100 * next()
			span := 50 * next() * next()
			hi := lo + span
			bar := &orm.SeriesOHLCV{Low: lo, High: hi, Open: lo + span*next(), Close: lo + span*next()}
			if i%7 == 0 {
				bar.Open = lo // open at an extreme
			} else if i%11 == 0 {
				bar.Open = hi
			}
			for _, rate := range []float64{0, 0.01, next(), next(), 0.5, 0.998, 1} {
				px, h, l := p.PriceRange(bar, rate)
				const eps = 1e-9
				if px < lo-eps || px > hi+eps || h > hi+eps || l < lo-eps || l > px+eps || h < px-eps {
					t.Fatalf("legacy=%v bar O%v H%v L%v C%v rate %v: price %v range [%v,%v] leaves [%v,%v]", legacy, bar.Open, hi, lo, bar.Close, rate, px, l, h, lo, hi)
				}
			}
		}
	}
}

func TestMatchProtectionCrossedFillsAtOpen(t *testing.T) {
	bar := &orm.SeriesOHLCV{Time: 0, EndMS: 60000, Open: 100, High: 102, Low: 99, Close: 101}
	// long position, stop-loss above the whole bar: not reachable by price, but already crossed
	fill := (OHLCProfile{}).MatchProtection(bar, false, &OHLCProtection{Price: 110, Crossed: true}, nil, 0, 60, 60000)
	if !fill.HitSL || !fill.Ready || fill.Price != 100 || fill.Rate != 0 {
		t.Fatalf("stop-loss: %+v", fill)
	}
	// a crossed take-profit limit better than the market rests as a limit
	fill = (OHLCProfile{}).MatchProtection(bar, false, nil, &OHLCProtection{Price: 110, Limit: 110, Crossed: true}, 0, 60, 60000)
	if fill.Ready {
		t.Fatalf("take-profit limit above the bar filled: %+v", fill)
	}
}
