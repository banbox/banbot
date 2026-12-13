package live

import (
	"bytes"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestHubCommandAndSpiderCompatibility(t *testing.T) {
	for _, name := range []string{"hub", "spider"} {
		root := &cobra.Command{Use: "banbot"}
		root.AddCommand(NewHub())
		command, _, err := root.Find([]string{name})
		if err != nil || command.Name() != "hub" || command.Flags().Lookup("execution-socket") == nil {
			t.Fatalf("%s does not select hub: %v", name, err)
		}
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		root.SetArgs([]string{name, "--help"})
		if err := root.Execute(); err != nil || !strings.Contains(out.String(), "--execution-socket") {
			t.Fatal("hub help", out.String(), err)
		}
	}
}

func TestNoLifecycleFlagReachesProcess(t *testing.T) {
	for name, build := range map[string]func() (*cobra.Command, func() bool){
		"trade": func() (*cobra.Command, func() bool) {
			o := &TradeOptions{}
			c := &cobra.Command{Use: "trade"}
			o.Bind(c.Flags())
			return c, func() bool { return o.Run().Process.NoLifecycle }
		},
		"hub": func() (*cobra.Command, func() bool) {
			o := &HubOptions{}
			c := &cobra.Command{Use: "hub"}
			o.Bind(c.Flags())
			return c, func() bool { p := o.Process(); o.NoLifecycleFlag.Apply(&p); return p.NoLifecycle }
		},
	} {
		cmd, got := build()
		if got() {
			t.Fatalf("%s: lifecycle disabled by default", name)
		}
		if err := cmd.ParseFlags([]string{"--no-lifecycle"}); err != nil {
			t.Fatal(err)
		}
		if !got() {
			t.Fatalf("%s: --no-lifecycle ignored", name)
		}
	}
}
