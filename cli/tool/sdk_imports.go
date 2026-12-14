package tool

import (
	"fmt"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/internal/sdkset"
	"github.com/spf13/cobra"
)

// NewSDKImports is `tool sdk-imports`: the stable import set of strategy projects (packages, per-package mode and
// symbols) generated from the definitions the architecture guard enforces, so a consumer can sync its allowlist
// instead of copying it. `--json` prints the versioned sdkset.Export.
func NewSDKImports() *cobra.Command {
	cmd := &cobra.Command{Use: "sdk-imports", Short: "list the stable import set of strategy projects", Args: cobra.NoArgs}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		out := cmd.OutOrStdout()
		for _, p := range sdkset.Build().Packages {
			switch p.Mode {
			case sdkset.ModePackage:
				fmt.Fprintf(out, "%s\tpackage\t%d symbols\n", p.ImportPath, len(p.Symbols))
			case sdkset.ModeSymbols:
				fmt.Fprintf(out, "%s\tsymbols\t%d names, %d symbols\n", p.ImportPath, len(p.Names), len(p.Symbols))
			default:
				fmt.Fprintf(out, "%s\t%s\n", p.ImportPath, p.Mode)
			}
		}
		return nil
	}
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) { return sdkset.Build(), nil })
	return cmd
}
