package entry

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"encoding/json"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banexg"
)

// `backtest --progress-format json` writes progress lines as the phases advance: more than the first `init` line,
// non-decreasing pct inside [0, 1], and a final line with pct == 1 on success.
func TestBacktestProgressJSONLines(t *testing.T) {
	glRegisterStrategies()
	v := glVariants[0]
	old := glSyms
	glSyms = v.syms[:2]
	defer func() { glSyms = old }()
	bars := glGenBars()
	perSym := make([][]e2eBar, len(glSyms))
	for _, b := range bars {
		perSym[b.sym] = append(perSym[b.sym], e2eBar{MS: b.ms, O: b.o, H: b.h, L: b.l, C: b.c, V: 100_000})
	}
	e2eRun(t, "progress_json", func(env *e2eEnv) *e2eSetup {
		markets := make([]*banexg.Market, len(glSyms))
		for i, s := range glSyms {
			markets[i] = glMarketOf(s, v.market)
		}
		inss := env.Seed(env.Venue("binance", v.market, markets...))
		for i, s := range glSyms {
			env.InsertBars(inss[s], glTF, perSym[i])
		}
		cfg := fmt.Sprintf(`
markets:
  crypto: {venue: binance, type: %s, quote: [USDT]}
base_currency: USDT
stake_amount: 200
leverage: 1
wallet_amounts: {USDT: 20000}
run_timeframes: [%s]
pairs: [%s]
run_policy:
  - name: bl:ma_cross
    dirt: long
`, v.market, glTF, strings.Join(glSyms, ", "))
		prgPath := filepath.Join(env.T.TempDir(), "progress.jsonl")
		prg, err := os.Create(prgPath)
		if err != nil {
			t.Fatal(err)
		}
		env.T.Cleanup(func() { _ = prg.Close() })
		setup := &e2eSetup{Config: cfg, TimeStart: "2024-01-01T00:00:00Z", TimeEnd: "2024-01-20T00:00:00Z"}
		setup.Options = func(o *RunOptions) {
			o.ProgressJSON, o.ProgressFD = true, int(prg.Fd())
		}
		setup.Checks = func(t *testing.T, _ *e2eResult) {
			f, err := os.Open(prgPath)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			var events []cliui.ProgressEvent
			sc := bufio.NewScanner(f)
			for sc.Scan() {
				var ev cliui.ProgressEvent
				if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
					t.Fatalf("progress line %q: %v", sc.Text(), err)
				}
				events = append(events, ev)
			}
			if len(events) < 2 {
				t.Fatalf("want >= 2 progress lines, got %d: %+v", len(events), events)
			}
			prev := 0.0
			for _, ev := range events {
				if ev.Pct < prev || ev.Pct > 1 {
					t.Fatalf("pct not monotonic in [0,1]: %+v", events)
				}
				prev = ev.Pct
			}
			if last := events[len(events)-1]; last.Pct != 1 {
				t.Fatalf("last progress line pct = %v, want 1: %+v", last.Pct, events)
			}
			t.Logf("%d progress lines, phases: first %s last %s", len(events), events[0].Phase, events[len(events)-1].Phase)
		}
		return setup
	})
}
