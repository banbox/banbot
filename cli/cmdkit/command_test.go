package cmdkit

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

type captureOptions struct {
	Common
	Deadlock
	PairFlags
	BTStrictFlag
}

func (o *captureOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.PairFlags.Bind(fs)
	o.BTStrictFlag.Bind(fs)
}

func (o *captureOptions) Validate() error { return nil }

func (o *captureOptions) Process() entry.Process {
	return Build(&o.Common, &o.PairFlags, &o.BTStrictFlag)
}

func runCapture(t *testing.T, args ...string) entry.Process {
	t.Helper()
	var got entry.Process
	command := Command("capture", "capture args", &captureOptions{}, func(_ context.Context, o *captureOptions) error {
		got = o.Process()
		return nil
	})
	root := &cobra.Command{Use: "test"}
	root.AddCommand(command)
	root.SetArgs(append([]string{"capture"}, args...))
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestCommandParsesRepeatedConfigFlags(t *testing.T) {
	got := runCapture(t, "--config", "first.yml", "--config", "second.yml", "--pairs", "BTC/USDT,ETH/USDT")
	if want := []string{"first.yml", "second.yml"}; !reflect.DeepEqual([]string(got.Load.Configs), want) {
		t.Fatalf("configs = %v, want %v", got.Load.Configs, want)
	}
	if want := []string{"BTC/USDT", "ETH/USDT"}; !reflect.DeepEqual(got.Load.Pairs, want) {
		t.Fatalf("pairs = %v, want %v", got.Load.Pairs, want)
	}
	if !got.Load.ExplicitFlags["pairs"] || got.Load.ExplicitFlags["timeframes"] {
		t.Fatalf("explicit flags = %v", got.Load.ExplicitFlags)
	}
}

func TestStrictFlagPopulatesLoadOptions(t *testing.T) {
	for _, tc := range []struct {
		flag    string
		want    bool
		wantSet bool
	}{
		{want: false, wantSet: false},
		{flag: "--bt-strict", want: true, wantSet: true},
		{flag: "--bt-strict=false", want: false, wantSet: true},
	} {
		var args []string
		if tc.flag != "" {
			args = append(args, tc.flag)
		}
		got := runCapture(t, args...)
		if got.Load.BTStrictSet != tc.wantSet || got.Load.BTStrict != tc.want {
			t.Fatalf("%q populated load options = %+v", tc.flag, got.Load)
		}
	}
}

func TestCommandPassesCallerContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	called := false
	cmd := Command("capture", "capture", &captureOptions{}, func(got context.Context, o *captureOptions) error {
		called = true
		if got != ctx || !o.NoDefault {
			t.Fatal("command lost caller context or arguments")
		}
		return nil
	})
	cmd.SetArgs([]string{"--no-default"})
	if err := cmd.ExecuteContext(ctx); err != nil || !called {
		t.Fatal(err, called)
	}
}
