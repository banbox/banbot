package research

import (
	"strings"
	"testing"
)

func TestParseBacktestTask(t *testing.T) {
	task, err := ParseBacktestTask(strings.Split("--out $backtest/a --config c.yml --separate --prg uiPrg --net-off", " "))
	if err != nil {
		t.Fatal(err)
	}
	opts := task.Options
	if opts.Out != "$backtest/a" || !opts.Separate || opts.Progress != "uiPrg" || !opts.NetOff || task.Mode != "" ||
		len(opts.Load.Configs) != 1 || opts.Load.Configs[0] != "c.yml" {
		t.Fatalf("unexpected task %+v", task)
	}
	if task, err = ParseBacktestTask(strings.Split("--mode events --out o", " ")); err != nil || task.Mode != "events" {
		t.Fatalf("mode = %q, %v", task.Mode, err)
	}
	if _, err := ParseBacktestTask([]string{"--no-such-flag"}); err == nil {
		t.Fatal("unknown flag must fail")
	}
}

func TestResearchOutFlag(t *testing.T) {
	flag := NewResearch().Flags().Lookup("out")
	if flag == nil {
		t.Fatal("research has no --out")
	}
	opts := &Options{}
	opts.Out = "$research/a"
	if opts.Run().Out != "$research/a" {
		t.Fatalf("--out is not passed to the run: %+v", opts.Run())
	}
}
