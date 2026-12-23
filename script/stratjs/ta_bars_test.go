package stratjs

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banbot/script"
)

// ctx.ta over plain closed bars evaluates incremental indicators over the whole window, not just the last bar.
func TestBarsTA(t *testing.T) {
	const hour = int64(3600_000)
	var bars []map[string]any
	for i := range 30 {
		c := float64(100 + i)
		bars = append(bars, map[string]any{"time": int64(1_700_000_000_000) + int64(i)*hour, "open": c, "high": c + 1, "low": c - 1,
			"close": c, "volume": 1.0})
	}
	p, err := script.Compile("s", `const meta={name:'s',slot:'signal'};
function onBar(ctx){ return [ctx.ta.sma(5), ctx.ta.rsi(14), ctx.ta.get('close', 1), ctx.ta.sma(3,'high'), ctx.ta.sma(5)]; }`, "")
	if err != nil {
		t.Fatal(err)
	}
	res, err := p.Call(context.Background(), script.CallInput{Slot: script.SlotSignal,
		Input: map[string]any{"ta": BarsTA("BTC/USDT", "1h", bars)}}, true)
	if err != nil {
		t.Fatal(err)
	}
	got := res.Output.([]any)
	for i, want := range []float64{127, 100, 128, 129, 127} {
		f, _ := scriptFloat(got[i])
		if math.Abs(f-want) > 1e-9 {
			t.Fatalf("value %d = %v, want %v (all %v)", i, got[i], want, got)
		}
	}
}
