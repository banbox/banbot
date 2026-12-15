package tool

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/opt/repro"
	"github.com/spf13/cobra"
)

// NewCompareOrders is `tool compare-orders`: it compares the orders of two backtest report directories (or two
// orders.csv files) order by order, to check that a converted strategy and configuration reproduce the results of
// the old ones. Exit status 0 when equal, 1 when the orders differ.
func NewCompareOrders() *cobra.Command {
	var explainedPath, caseName string
	cmd := &cobra.Command{Use: "compare-orders OLD NEW", Short: "compare the orders of two backtest reports (exit 0 equal, 1 different)", Args: cobra.ExactArgs(2)}
	cmd.Flags().StringVar(&explainedPath, "explained", "", "JSON file with the known, documented differences: [{\"key\",\"field\",\"reason\"}]")
	cmd.Flags().StringVar(&caseName, "case", "", "apply only the --explained entries without a case and those of this case name (a comparison is named e.g. demo@real)")
	cmdkit.AddJSONQuery(cmd, func(_ *cobra.Command, args []string) (any, error) {
		var explained []repro.ExplainedDiff
		if explainedPath != "" {
			raw, err := os.ReadFile(explainedPath)
			if err != nil || json.Unmarshal(raw, &explained) != nil {
				return nil, cmdkit.Fail("invalid_arguments", "--explained must be a readable JSON array of {key, field, reason}.")
			}
		}
		explained = repro.ExplainedFor(explained, caseName)
		oldDir, newDir := args[0], args[1]
		if info, err := os.Stat(oldDir); err == nil && !info.IsDir() {
			oldDir = filepath.Dir(oldDir)
		}
		if info, err := os.Stat(newDir); err == nil && !info.IsDir() {
			newDir = filepath.Dir(newDir)
		}
		res, err := repro.CompareOrderDirs(oldDir, newDir, explained)
		if err != nil {
			return nil, cmdkit.Fail("invalid_artifact", fmt.Sprintf("Both arguments must be report directories with an orders.csv (%v).", err))
		}
		if !res.Equal {
			return res, cmdkit.QueryExit{Code: 1}
		}
		return res, nil
	})
	return cmd
}
