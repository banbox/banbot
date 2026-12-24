package tool

import (
	"errors"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
)

// NewNewLedger is `tool new-ledger`: it archives a stopped robot's ledger, journal and order database together, so
// that its next start opens a new ledger. Nothing is deleted.
func NewNewLedger() *cobra.Command {
	cmd := &cobra.Command{Use: "new-ledger <data dir> --name <robot name>",
		Short: "archive a stopped robot's ledger, journal and order database so that it starts a new ledger", Args: cobra.ExactArgs(1)}
	var name string
	var dryRun bool
	cmd.Flags().StringVar(&name, "name", "", "the robot's name in its configuration (its accounts are <name> and <name>_*)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only list what would be moved")
	_ = cmd.MarkFlagRequired("name")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		report, err := entry.StartNewLedger(cmd.Context(), args[0], name, dryRun)
		if errors.Is(err, entry.ErrNewLedgerRunning) {
			return nil, cmdkit.Fail("robot_running", "The robot is running. Stop it first; nothing was moved.")
		}
		if err != nil {
			return nil, cmdkit.Fail("invalid_arguments", err.Error())
		}
		return report, nil
	})
	return cmd
}
