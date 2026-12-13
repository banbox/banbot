package cli

import (
	"bytes"
	"testing"
)

func TestBacktestCommandsExposeStrictFlag(t *testing.T) {
	root := NewRootCommand()
	for _, path := range [][]string{
		{"backtest"}, {"optimize"}, {"bt-opt"}, {"tool", "sim-bt"}, {"tool", "test-pickers"}, {"tool", "bt-result"},
	} {
		command, _, err := root.Find(path)
		if err != nil {
			t.Fatal(err)
		}
		if command.Flags().Lookup("bt-strict") == nil {
			t.Fatalf("%v does not expose --bt-strict", path)
		}
	}
}

func TestOptimizeInternalFlagsAreHidden(t *testing.T) {
	root := NewRootCommand()
	command, _, err := root.Find([]string{"optimize"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"workbench-spec"} {
		flag := command.Flags().Lookup(name)
		if flag == nil || !flag.Hidden {
			t.Fatalf("flag %s must exist and be hidden: %+v", name, flag)
		}
	}
	if command.Flags().Lookup("sampler-seed") == nil {
		t.Fatal("--sampler-seed missing")
	}
}

func TestMarketFlagIsBoundOnMarketTools(t *testing.T) {
	for _, path := range [][]string{{"kline", "load"}, {"kline", "agg"}, {"kline", "export"}, {"kline", "purge"}, {"kline", "adj-calc"}, {"kline", "adj-export"}, {"kline", "correct"}, {"kline", "repair-ranges"}, {"kline", "verify"}, {"tool", "corr"}, {"tool", "test-live-bars"}} {
		cmd, _, err := NewRootCommand().Find(path)
		if err != nil || cmd.Flags().Lookup("market") == nil {
			t.Fatalf("%v: no --market flag (%v)", path, err)
		}
	}
}

func TestStrategyCommandsHaveHelp(t *testing.T) {
	for _, name := range []string{"research", "backtest", "trade"} {
		fresh := NewRootCommand()
		fresh.SetArgs([]string{name, "--help"})
		fresh.SetOut(&bytes.Buffer{})
		if err := fresh.Execute(); err != nil {
			t.Fatal(err)
		}
	}
}
