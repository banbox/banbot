package sandbox

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
)

func TestMain(m *testing.M) {
	switch os.Getenv("SandboxTestChild") {
	case "replay":
		if err := ServeReplay(context.Background(), nil); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	case "hog": // a handler no in-engine bound stops
		_ = Serve(context.Background(), func(context.Context, []byte) (any, error) {
			var keep [][]byte
			for {
				b := make([]byte, 1<<20)
				for i := range b {
					b[i] = 1
				}
				keep = append(keep, b)
				if len(keep) < 0 {
					return keep, nil
				}
			}
		})
		os.Exit(0)
	case "sleep":
		_ = Serve(context.Background(), func(context.Context, []byte) (any, error) { time.Sleep(time.Hour); return nil, nil })
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func child(kind string) *exec.Cmd {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "SandboxTestChild="+kind)
	return cmd
}

func rule(t *testing.T, body string) signal.RuleSpec {
	t.Helper()
	source := "const meta={name:'r',slot:'signal',capabilities:['notify']};\n" + body
	p, err := script.Compile("r", source, script.SlotSignal)
	if err != nil {
		t.Fatal(err)
	}
	return signal.RuleSpec{ID: "r", Version: 1, Hash: p.Hash, Source: source,
		Activation: signal.Activation{Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1m"}}}
}

func request(t *testing.T, body string) ReplayRequest {
	const base = 1_700_000_040_000
	var rows []map[string]any
	for i := range 30 {
		rows = append(rows, map[string]any{"time": int64(base + i*60_000), "open": 1.0, "high": 2.0, "low": 0.5, "close": float64(i), "volume": 3.0})
	}
	return ReplayRequest{ReplayRequest: signal.ReplayRequest{Rule: rule(t, body), FromMS: base + 60_000, ToMS: base + 30*60_000},
		Bars: []BarSet{{Symbol: "BTC/USDT", TimeFrame: "1m", Rows: rows}}}
}

func TestReplayInChild(t *testing.T) {
	res, err := RunReplay(context.Background(), child("replay"), request(t, "function onBar(ctx){ if(ctx.bar.close===20) ctx.notify('info','twenty') }"), Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Result == nil || res.Result.Fires != 1 || res.Result.Evaluations < 25 || len(res.Result.Errors) != 0 {
		t.Fatalf("%+v", res.Result)
	}
	compile := request(t, "function onBar(ctx){}")
	compile.CompileOnly = true
	if res, err = RunReplay(context.Background(), child("replay"), compile, Limits{}); err != nil || res.Hash != compile.Rule.Hash {
		t.Fatal(res, err)
	}
	broken := compile
	broken.Rule.Source += "\n"
	broken.Rule.Hash = "nope"
	if _, err = RunReplay(context.Background(), child("replay"), broken, Limits{}); err == nil || !strings.Contains(err.Error(), "hash") {
		t.Fatal(err)
	}
}

func TestChildLimits(t *testing.T) {
	start := time.Now()
	err := Run(context.Background(), child("hog"), struct{}{}, nil, Limits{MemoryBytes: 200 << 20, Timeout: 30 * time.Second})
	if !errors.Is(err, ErrMemory) {
		t.Fatal(err)
	}
	if time.Since(start) > 20*time.Second {
		t.Fatal(time.Since(start))
	}
	err = Run(context.Background(), child("sleep"), struct{}{}, nil, Limits{Timeout: 500 * time.Millisecond})
	if !errors.Is(err, ErrTimeout) {
		t.Fatal(err)
	}
	// the hostile rule of the review dies with the child or is refused inside it, never in this process
	res, err := RunReplay(context.Background(), child("replay"), request(t, "function onBar(ctx){ let s='x'.repeat(4194304); for(;;) s=s+s; }"), Limits{MemoryBytes: 200 << 20})
	if err == nil && len(res.Result.Errors) == 0 {
		t.Fatal(res.Result)
	}
}
