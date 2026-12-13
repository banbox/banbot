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
