package tool

import (
	"errors"
	"strings"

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
	var dryRun, force bool
	cmd.Flags().StringVar(&name, "name", "", "the robot's name in its configuration (its accounts are <name> and <name>_*)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only list what would be moved")
	cmd.Flags().BoolVar(&force, "force-with-open-positions", false, "archive even when the ledger holds open positions or working orders; nobody manages them afterwards")
	_ = cmd.MarkFlagRequired("name")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		report, err := entry.StartNewLedger(cmd.Context(), args[0], name, dryRun, force)
		if errors.Is(err, entry.ErrNewLedgerRunning) {
			return nil, cmdkit.Fail("robot_running", "The robot is running. Stop it first; nothing was moved.")
		}
		if errors.Is(err, entry.ErrNewLedgerOpen) {
			lines := make([]string, len(report.Unmanaged))
			for i, h := range report.Unmanaged {
				lines[i] = h.String()
			}
			return nil, cmdkit.Fail("open_positions", "Nothing was moved. These would become unmanaged:\n"+strings.Join(lines, "\n")+
				"\nClose them at the venue first, or pass --force-with-open-positions.")
		}
		if err != nil {
			return nil, cmdkit.Fail("invalid_arguments", err.Error())
		}
		return report, nil
	})
	return cmd
}
