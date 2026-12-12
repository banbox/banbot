package marketstate

import (
	"sync"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func spotIns(id int32, symbol, base, quote string) *orm.Instrument {
	return &orm.Instrument{ID: id, Scope: "test", Kind: orm.KindSpot, Symbol: symbol, Base: base, Quote: quote, Settle: quote}
}

func TestPriceStateParityQuoteAliasesBaseCurrency(t *testing.T) {
	ins := &orm.Instrument{ID: 1, Scope: "china", Kind: orm.KindFuture, Symbol: "IF2409", Base: "IF", Quote: "CNY", Settle: "CNY"}
	prices := NewPriceState()
	prices.SetParityCurrencies("CNY")
	prices.SetPriceAt(1000, ins, 102, 98)
	prices.SetBarPriceAt(1000, ins, 100)
	if got := prices.GetPriceSafeExpAt(1000, ins.ID, banexg.OdSideBuy, 0); got != 98 {
		t.Fatalf("instrument buy price = %v, want 98", got)
	}
	if got := prices.GetCcyPriceAt(1000, "IF", banexg.OdSideBuy, 0); got != 98 {
		t.Fatalf("base currency buy alias = %v, want 98", got)
	}
	if got := prices.GetCcyLastBarPrice("IF"); got != 100 {
		t.Fatalf("base currency bar alias = %v, want 100", got)
	}
}

func TestPriceStateNonParityQuoteHasNoCurrencyAlias(t *testing.T) {
	ins := &orm.Instrument{ID: 1, Scope: "china", Kind: orm.KindFuture, Symbol: "AU2406", Base: "AU", Quote: "XXX", Settle: "XXX"}
	prices := NewPriceState()
	prices.SetPriceAt(1000, ins, 102, 98)
	prices.SetBarPriceAt(1000, ins, 104)
	if got := prices.GetCcyPriceAt(1000, "AU", banexg.OdSideBuy, Day10MSecs); got != -1 {
		t.Fatalf("non-fiat base alias = %v, want -1", got)
	}
	if got := prices.GetPriceSafeExpAt(1000, ins.ID, banexg.OdSideBuy, Day10MSecs); got != 98 {
		t.Fatalf("raw buy price = %v, want 98", got)
	}
	if got := prices.GetLastBarPriceAt(ins.ID); got != 104 {
		t.Fatalf("raw bar price = %v, want 104", got)
	}
}

func TestPriceStateSetPricesAtPerInstrument(t *testing.T) {
	a, b := spotIns(1, "AAA", "AAA", "XXX"), spotIns(2, "BBB", "BBB", "XXX")
	prices := NewPriceState()
	prices.SetPricesAt(1000, []PricePoint{{Ins: a, Price: 103}, {Ins: b, Price: 7}, {Ins: nil, Price: 1}}, banexg.OdSideSell)
	if got := prices.GetPriceSafeExpAt(1000, a.ID, banexg.OdSideSell, Day10MSecs); got != 103 {
		t.Fatalf("a sell price = %v, want 103", got)
	}
	if got := prices.GetPriceSafeExpAt(1000, b.ID, banexg.OdSideSell, Day10MSecs); got != 7 {
		t.Fatalf("b sell price = %v, want 7", got)
	}
	if got := prices.GetPriceSafeExpAt(1000, a.ID, banexg.OdSideBuy, Day10MSecs); got != -1 {
		t.Fatalf("a buy price = %v, want -1 (only sell side written)", got)
	}
}

// One symbol listed in two markets is two instruments (two sids): their prices must not collide.
func TestPriceStateKeepsSameSymbolOfTwoMarketsSeparate(t *testing.T) {
	a1 := &orm.Instrument{ID: 1, Scope: "m1", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "XXX", Settle: "XXX"}
	a2 := &orm.Instrument{ID: 2, Scope: "m2", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "XXX", Settle: "XXX"}
	prices := NewPriceState()
	prices.SetPriceAt(1000, a1, 11, 9)
	prices.SetBarPriceAt(1000, a1, 10)
	if got := prices.GetPriceSafeExpAt(1000, a2.ID, "", Day10MSecs); got != -1 {
		t.Fatalf("m1 price leaked into m2 = %v", got)
	}
	if got := prices.GetLastBarPriceAt(a2.ID); got != -1 {
		t.Fatalf("m1 bar price leaked into m2 = %v", got)
	}
	prices.SetPriceAt(2000, a2, 202, 198)
	prices.SetBarPriceAt(2000, a2, 200)
	if got := prices.GetPriceSafeExpAt(2000, a1.ID, "", Day10MSecs); got != 10 {
		t.Fatalf("m1 mid price = %v, want 10", got)
	}
	if got := prices.GetPriceSafeExpAt(2000, a2.ID, "", Day10MSecs); got != 200 {
		t.Fatalf("m2 mid price = %v, want 200", got)
	}
	if got := prices.GetLastBarPriceAt(a1.ID); got != 10 {
		t.Fatalf("m1 bar price = %v, want 10", got)
	}
	if got := prices.GetLastBarPriceAt(a2.ID); got != 200 {
		t.Fatalf("m2 bar price = %v, want 200", got)
	}
	if got := prices.GetLastBarTimeAt(a1.ID); got != 1000 {
		t.Fatalf("m1 bar time = %v, want 1000", got)
	}
	if got := prices.GetLastBarTimeAt(a2.ID); got != 2000 {
		t.Fatalf("m2 bar time = %v, want 2000", got)
	}
}

func TestPriceStatesAreIsolated(t *testing.T) {
	btc := spotIns(1, "BTC/USDT", "BTC", "USDT")
	au := &orm.Instrument{ID: 2, Scope: "china", Kind: orm.KindFuture, Symbol: "AU2406", Base: "AU", Quote: "XXX", Settle: "XXX"}
	binance, china := NewPriceState(), NewPriceState()

	binance.SetPriceAt(1000, btc, 12, 10)
	binance.SetBarPriceAt(1000, btc, 11)
	china.SetPriceAt(1000, au, 102, 98)
	china.SetBarPriceAt(1000, au, 104)

	if got := china.GetPriceSafeExpAt(1000, btc.ID, "", Day10MSecs); got != -1 {
		t.Fatalf("binance order-book price leaked into china = %v", got)
	}
	if got := china.GetLastBarPriceAt(btc.ID); got != -1 {
		t.Fatalf("binance bar price leaked into china = %v", got)
	}
	if got := china.GetPriceSafeExpAt(1000, au.ID, banexg.OdSideBuy, Day10MSecs); got != 98 {
		t.Fatalf("china buy price = %v, want 98", got)
	}
	if got := china.GetLastBarPriceAt(au.ID); got != 104 {
		t.Fatalf("china bar price = %v, want 104", got)
	}
	if got := binance.GetPriceSafeExpAt(1000, btc.ID, banexg.OdSideBuy, Day10MSecs); got != 10 {
		t.Fatalf("binance buy price = %v, want 10", got)
	}
	if got := binance.GetPriceSafeExpAt(1000, btc.ID, banexg.OdSideSell, Day10MSecs); got != 12 {
		t.Fatalf("binance sell price = %v, want 12", got)
	}
	if got := binance.GetLastBarPriceAt(btc.ID); got != 11 {
		t.Fatalf("binance bar price = %v, want 11", got)
	}
	if got := binance.GetPriceSafeExpAt(1000, au.ID, banexg.OdSideBuy, Day10MSecs); got != -1 {
		t.Fatalf("china price leaked into binance = %v", got)
	}
}

func TestRuntimeMarketStatesKeepPricesSeparate(t *testing.T) {
	ins := &orm.Instrument{ID: 1, Scope: "china", Kind: orm.KindFuture, Symbol: "IF2409", Base: "IF", Quote: "XXX", Settle: "XXX"}
	first, second := NewMarketState(), NewMarketState()
	first.Prices.SetBarPriceAt(1000, ins, 100)
	if got := first.Prices.GetLastBarPriceAt(ins.ID); got != 100 {
		t.Fatalf("first runtime price = %v, want 100", got)
	}
	if got := second.Prices.GetLastBarPriceAt(ins.ID); got != -1 {
		t.Fatalf("first runtime price leaked into the second = %v", got)
	}
}

func TestPairCopiedStateConcurrentReadersKeepMaximumBarMs(t *testing.T) {
	state := NewPairCopiedState()
	const workers = 8
	const readers = 4
	const updates = 32

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers + readers)
	for reader := 0; reader < readers; reader++ {
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < workers*updates; i++ {
				_ = state.GetPairCopieds()
				_ = state.LastBarMs()
				_ = state.LastCopiedMs()
			}
		}()
	}
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer wg.Done()
			<-start
			for update := 0; update < updates; update++ {
				barMS := int64(worker*updates + update + 1)
				state.SetPairMsAt(barMS, 1, barMS, 60)
			}
		}(worker)
	}
	close(start)
	wg.Wait()

	want := int64(workers * updates)
	if got := state.LastBarMs(); got != want {
		t.Fatalf("last bar ms = %d, want maximum %d", got, want)
	}
	if got := state.LastCopiedMs(); got != want {
		t.Fatalf("last copied ms = %d, want maximum %d", got, want)
	}
	if got := state.GetPairCopieds()[1][0]; got < 1 || got > want {
		t.Fatalf("pair bar ms = %d, want a submitted value in [1, %d]", got, want)
	}
}

func TestPriceStateUsesExplicitTimestampAndKeepsSourcesSeparate(t *testing.T) {
	perp := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	eth := spotIns(2, "ETH/USDT", "ETH", "USDT")
	prices := NewPriceState()
	prices.SetPriceAt(1000, perp, 101, 99)

	if got := prices.GetPriceSafeExpAt(1000, perp.ID, banexg.OdSideBuy, 0); got != 99 {
		t.Fatalf("buy price = %v, want 99", got)
	}
	if got := prices.GetPriceSafeExpAt(1000, perp.ID, banexg.OdSideSell, 0); got != 101 {
		t.Fatalf("sell price = %v, want 101", got)
	}
	if got := prices.GetPriceSafeExpAt(1000, perp.ID, "", 0); got != 100 {
		t.Fatalf("mid price = %v, want 100", got)
	}
	if got := prices.GetLastBarPriceAt(perp.ID); got != -1 {
		t.Fatalf("bar price leaked from order book = %v", got)
	}

	prices.SetBarPriceAt(2000, eth, 22)
	if got := prices.GetPriceSafeExpAt(2000, eth.ID, "", 0); got != 22 {
		t.Fatalf("bar fallback price = %v, want 22", got)
	}
	if got := prices.GetPriceSafeExpAt(2001, eth.ID, "", 0); got != -1 {
		t.Fatalf("expired bar price = %v, want -1", got)
	}
	prices.SetParityCurrencies("USDT")
	if got := prices.GetCcyLastBarPrice("USDT"); got != 1 {
		t.Fatalf("parity price = %v, want 1", got)
	}
	if got := prices.GetCcyPriceAt(2000, "USDT", "", 0); got != 1 {
		t.Fatalf("fiat ccy price = %v, want 1", got)
	}
}

func TestPriceStateCcyPrices(t *testing.T) {
	prices := NewPriceState()
	prices.SetCcyPricesAt(1000, map[string]float64{"BTC": 50}, "")
	if got := prices.GetCcyPriceAt(1000, "BTC", "", 0); got != 50 {
		t.Fatalf("ccy price = %v, want 50", got)
	}
	if got := prices.GetCcyPriceAt(1000, "ETH", "", 0); got != -1 {
		t.Fatalf("unknown ccy price = %v, want -1", got)
	}
}

func TestPriceStateRejectsInvalidSide(t *testing.T) {
	defer func() {
		if got := recover(); got != "invalid side: invalid, use `banexg.OdSideBuy/OdSideSell` or ''" {
			t.Fatalf("panic = %v", got)
		}
	}()
	NewPriceState().SetPricesAt(1000, []PricePoint{{Ins: spotIns(1, "BTC/USDT", "BTC", "USDT"), Price: 1}}, "invalid")
}

func BenchmarkPriceStateRead(b *testing.B) {
	ins := spotIns(1, "BTC/USDT:USDT", "BTC", "USDT")
	prices := NewPriceState()
	prices.SetPriceAt(1000, ins, 101, 99)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = prices.GetPriceSafeExpAt(1000, ins.ID, "", 0)
	}
}

func BenchmarkPriceStateWrite(b *testing.B) {
	ins := spotIns(1, "BTC/USDT:USDT", "BTC", "USDT")
	prices := NewPriceState()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prices.SetPriceAt(int64(i), ins, 101, 99)
	}
}

func TestPriceStrictExpireIsStricterThanSafeExpire(t *testing.T) {
	if PriceStrictExpireMS != 10000 || PriceStrictExpireMS >= PriceExpireMS {
		t.Fatalf("strict=%d safe=%d", PriceStrictExpireMS, PriceExpireMS)
	}
}

// Only the account base currency and the configured pegged tokens are worth 1; no currency is par by its name.
func TestPriceStateParityCurrencies(t *testing.T) {
	for _, tc := range []struct {
		name   string
		parity []string
		code   string
		want   float64
	}{
		{"base currency of a 24x7 account", []string{"USDT"}, "USDT", 1},
		{"base currency of an A-share account", []string{"CNY"}, "CNY", 1},
		{"configured stablecoin peg", []string{"USD", "USDT", "USDC"}, "USDC", 1},
		{"stablecoin is not par without a peg", []string{"CNY"}, "USDT", -1},
		{"another fiat is not par with the base", []string{"CNY"}, "USD", -1},
		{"fiat is not par when nothing is declared", nil, "USD", -1},
		{"a pair is never a currency", []string{"USDT"}, "BTC/USDT", -1},
	} {
		prices := NewPriceState()
		prices.SetParityCurrencies(tc.parity...)
		if got := prices.GetCcyPriceAt(1000, tc.code, "", Day10MSecs); got != tc.want {
			t.Errorf("%s: GetCcyPriceAt(%q) = %v, want %v", tc.name, tc.code, got, tc.want)
		}
		if got := prices.GetCcyLastBarPrice(tc.code); got != tc.want {
			t.Errorf("%s: GetCcyLastBarPrice(%q) = %v, want %v", tc.name, tc.code, got, tc.want)
		}
	}
	// pricing an instrument quoted in the base currency prices its base; one quoted in an undeclared peg does not
	prices := NewPriceState()
	prices.SetParityCurrencies("USDT")
	prices.SetBarPriceAt(1000, spotIns(1, "BTC/USDT", "BTC", "USDT"), 50)
	prices.SetBarPriceAt(1000, spotIns(2, "ETH/USDC", "ETH", "USDC"), 3)
	if got := prices.GetCcyLastBarPrice("BTC"); got != 50 {
		t.Fatalf("BTC alias = %v, want 50", got)
	}
	if got := prices.GetCcyLastBarPrice("ETH"); got != -1 {
		t.Fatalf("ETH priced in an undeclared peg must not alias, got %v", got)
	}
}
