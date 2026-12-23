package script

import (
	"context"
	"strings"
	"testing"
	"time"
)

type fakeMarket struct{}

func (fakeMarket) Ticker(_ context.Context, q MarketQuery) (Ticker, error) {
	return Ticker{Last: 101, Bid: 100, Ask: 102, TS: 7}, nil
}

func (fakeMarket) Funding(_ context.Context, q MarketQuery) (*Funding, error) {
	if q.Symbol == "BTC/USDT" {
		return nil, nil
	}
	return &Funding{Rate: 0.001, NextFundingMS: 9}, nil
}

func signalCall(t *testing.T, src, entry string, in map[string]any) (*Result, error) {
	t.Helper()
	p, err := Compile("s", src, "")
	if err != nil {
		t.Fatal(err)
	}
	return p.Call(context.Background(), CallInput{Entry: entry, Input: in, Timeout: time.Second,
		Granted:   []Capability{CapDataRead, CapQuery, CapNotify, CapTrade},
		Providers: Providers{Market: fakeMarket{}}}, true)
}

func TestSignalEntriesAndOrderIntents(t *testing.T) {
	src := `const meta={name:'s',slot:'signal',capabilities:['data.read','notify','trade']};
function onTick(ctx){
  const t = ctx.data.ticker(), f = ctx.data.funding('ETH/USDT:USDT');
  if (ctx.data.funding('BTC/USDT') !== null) throw new Error('spot funding must be null');
  ctx.notify('info', [t.last, t.bid, t.ask, t.ts, f.rate, f.nextFundingMs].join(','));
  ctx.setStop({orderId: 5, price: 90});
  ctx.exit({orderId: 6, tag: 'x'});
}`
	p, err := Compile("s", src, "")
	if err != nil {
		t.Fatal(err)
	}
	if !p.HasEntry(EntryOnTick) || p.HasEntry(EntryOnBar) {
		t.Fatal("entries")
	}
	res, err := signalCall(t, src, EntryOnTick, map[string]any{"symbol": "BTC/USDT"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Notices[0].Message != "101,100,102,7,0.001,9" {
		t.Fatalf("market data: %q", res.Notices[0].Message)
	}
	if len(res.Intents) != 2 {
		t.Fatalf("intents %+v", res.Intents)
	}
	// an intent by order id does not inherit the trigger symbol
	if in := res.Intents[0]; in.Action != ActionSetStop || in.OrderID != 5 || in.Price != 90 || in.Symbol != "" || in.Args != nil {
		t.Fatalf("set_stop %+v", in)
	}
	if in := res.Intents[1]; in.Action != ActionExit || in.OrderID != 6 || in.Symbol != "" || in.Tag != "x" {
		t.Fatalf("exit %+v", in)
	}
	// an entry the program does not define is a no-op
	if res, err = signalCall(t, src, EntryOnOrder, nil); err != nil || len(res.Intents)+len(res.Notices) != 0 {
		t.Fatal(res, err)
	}
	if _, err = Compile("s", `const meta={name:'s',slot:'signal'}; function run(ctx){}`, ""); err == nil {
		t.Fatal("a signal script without onBar/onTick/onOrder must be refused")
	}
}

func TestSignalIntentArgumentsAreRefused(t *testing.T) {
	for name, call := range map[string]string{
		"setStop without id":    `ctx.setStop({price: 1})`,
		"setStop without price": `ctx.setStop({orderId: 1})`,
		"fractional id":         `ctx.exit({orderId: 1.5})`,
		"string id":             `ctx.exit({orderId: '1'})`,
		"enter by id":           `ctx.enter({side:'long', orderId: 1})`,
		"price on exit":         `ctx.exit({orderId: 1, price: 2})`,
		"negative price":        `ctx.setStop({orderId: 1, price: -1})`,
	} {
		src := `const meta={name:'s',slot:'signal',capabilities:['trade']}; function onBar(ctx){ ` + call + ` }`
		if _, err := signalCall(t, src, EntryOnBar, map[string]any{"symbol": "BTC/USDT"}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Strategy scripts have no order-id or setStop path, so they are refused instead of ignored.
func TestStrategySlotRefusesOrderAddressing(t *testing.T) {
	for _, call := range []string{`ctx.setStop({orderId:1, price:2})`, `ctx.exit({orderId:1})`} {
		p, err := Compile("s", `const meta={name:'s',slot:'strategy',capabilities:['trade']}; function onBar(ctx){ `+call+` }`, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.Call(context.Background(), CallInput{Granted: []Capability{CapTrade}}, true); err == nil {
			t.Errorf("%s: accepted in a strategy script", call)
		}
	}
}

func TestSandboxBoundsNativeAllocations(t *testing.T) {
	for _, expr := range []string{
		`'x'.repeat(1e9)`, `'x'.padStart(1e9)`, `'x'.padEnd(1e9)`, `new Array(1e8).fill(0)`, `new Array(1e8).join('x')`,
		`Array.from({length:1e9})`, `new Uint8Array(1e9)`,
	} {
		p, err := Compile("s", `const meta={name:'s',slot:'signal'}; function onBar(ctx){ `+expr+`; }`, "")
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if _, err = p.Call(context.Background(), CallInput{Timeout: time.Second}, true); err == nil {
			t.Errorf("%s: not refused", expr)
		} else if strings.Contains(err.Error(), "timeout") || time.Since(start) > time.Second {
			t.Errorf("%s: ran instead of being refused: %v", expr, err)
		}
	}
	p, err := Compile("s", `const meta={name:'s',slot:'signal'}; function onBar(ctx){
  if ('ab'.repeat(2) !== 'abab' || [1,2].join('-') !== '1-2' || Array.from([1]).length !== 1 || new Array(2).fill(3)[1] !== 3) throw new Error('broken');
  for(;;){}
}`, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Call(context.Background(), CallInput{Timeout: 50 * time.Millisecond}, true); err == nil || !strings.Contains(err.Error(), "time budget") {
		t.Fatalf("endless loop: %v", err)
	}
}
