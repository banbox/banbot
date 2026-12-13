package entry

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/banbox/banbot/strat"
	"github.com/spf13/cobra"
)

// newListStratsCommand builds `list-strats`: the registered strategy names, optionally by prefix.
func newListStratsCommand() *cobra.Command {
	var prefix string
	command := &cobra.Command{
		Use:     "list-strats",
		Aliases: []string{"list_strats"},
		Short:   "list registered strategies",
		Args:    cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			fmt.Println(strings.Join(registeredStrategyNames(prefix), "\n"))
			return nil
		},
	}
	command.Flags().StringVar(&prefix, "prefix", "", "strategy name prefix")
	return command
}

// registeredStrategyNames returns the sorted names of the process-wide strategy table that start with prefix.
func registeredStrategyNames(prefix string) []string {
	names := slices.Sorted(maps.Keys(strat.SnapshotStrategyFactories()))
	return slices.DeleteFunc(names, func(name string) bool { return !strings.HasPrefix(name, prefix) })
}
