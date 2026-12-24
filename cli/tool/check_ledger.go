package tool

import (
	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
)

// NewCheckLedger is `tool check-ledger`: it reports whether stored account ledgers would be refused at start
// (money scale conflict, old contract units, changed rule version or units, inverse real trading). It reads the
// ledgers and public market metadata only, so it can run beside a live bot.
func NewCheckLedger() *cobra.Command {
	cmd := &cobra.Command{Use: "check-ledger <ledger.db | execution dir>", Short: "check whether stored account ledgers would be refused at start, read-only", Args: cobra.ExactArgs(1)}
	var account string
	cmd.Flags().StringVar(&account, "account", "", "check only this account's ledgers")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		report, err := entry.CheckLedgers(cmd.Context(), args[0], account)
		if err != nil {
			return nil, cmdkit.Fail("invalid_arguments", "The ledger path cannot be read.")
		}
		if report.Refused {
			// the report is the result; exit 2 like every JSON query whose subject failed its check
			return report, cmdkit.QueryExit{Code: 2}
		}
		return report, nil
	})
	return cmd
}
