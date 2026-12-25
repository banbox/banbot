package tool

import (
	"errors"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
)

// NewReleaseLease is `tool release-lease`: it removes the placement lease bindings of a stopped robot's ledgers, so
// that it can be run without the supervisor that bound them.
func NewReleaseLease() *cobra.Command {
	cmd := &cobra.Command{Use: "release-lease <data dir> --name <robot name>",
		Short: "remove the placement lease bindings of a stopped robot that no supervisor runs any more", Args: cobra.ExactArgs(1)}
	var name string
	var dryRun bool
	cmd.Flags().StringVar(&name, "name", "", "the robot's name in its configuration (its accounts are <name> and <name>_*)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only list the bindings")
	_ = cmd.MarkFlagRequired("name")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		report, err := entry.ReleaseLease(cmd.Context(), args[0], name, dryRun)
		if errors.Is(err, entry.ErrNewLedgerRunning) {
			return nil, cmdkit.Fail("robot_running", "The robot (or the Hub that owns its account) is running. Stop it first; nothing was changed.")
		}
		if errors.Is(err, entry.ErrLeaseStillValid) {
			return nil, cmdkit.Fail("lease_valid", err.Error())
		}
		if err != nil {
			return nil, cmdkit.Fail("invalid_arguments", err.Error())
		}
		return report, nil
	})
	return cmd
}
