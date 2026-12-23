package tool

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/banbox/banbot/strat"
	wstrategy "github.com/banbox/banbot/web/workspace/strategy"
	"github.com/spf13/cobra"
)

// newListStrats builds `list-strats`: the registered strategy names, optionally by prefix.
func newListStrats() *cobra.Command {
	var prefix, describe, engine string
	command := &cobra.Command{
		Use:     "list-strats",
		Aliases: []string{"list_strats"},
		Short:   "list registered strategies",
		Args:    cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			if describe != "" {
				return printDescription(describe, engine)
			}
			fmt.Println(strings.Join(registeredStrategyNames(prefix), "\n"))
			return nil
		},
	}
	command.Flags().StringVar(&prefix, "prefix", "", "strategy name prefix")
	command.Flags().StringVar(&describe, "describe", "", "print the parameters of this strategy or factor definition as JSON")
	command.Flags().StringVar(&engine, "engine", "", "engine of --describe: time_series or factor")
	return command
}

func printDescription(name, engine string) error {
	var reply wstrategy.Reply
	result, err := wstrategy.DescribeRegistered(name, engine)
	if err == nil {
		reply.Result, err = json.Marshal(result)
	}
	if err != nil {
		reply.Error = err.Error()
	}
	return json.NewEncoder(os.Stdout).Encode(reply)
}

// registeredStrategyNames returns the sorted names of the process-wide strategy table that start with prefix.
func registeredStrategyNames(prefix string) []string {
	names := slices.Sorted(maps.Keys(strat.SnapshotStrategyFactories()))
	return slices.DeleteFunc(names, func(name string) bool { return !strings.HasPrefix(name, prefix) })
}
