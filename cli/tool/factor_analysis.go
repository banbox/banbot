package tool

import (
	"errors"
	"io/fs"
	"os"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/factor/research"
	"github.com/spf13/cobra"
)

// NewFactorAnalysis is `tool factor-analysis DIR --json`: the single-factor analysis (IC, rank IC, quantile
// returns, top-quantile turnover) of a finished factor run directory (`research --out DIR`, factor `backtest --out
// DIR`), read from the evaluation events of its events artifact.
func NewFactorAnalysis() *cobra.Command {
	cmd := &cobra.Command{Use: "factor-analysis DIR", Short: "single-factor analysis (IC, RankIC, quantile returns, turnover) of a factor run directory (research --out / backtest --out)", Args: cobra.ExactArgs(1)}
	cmdkit.AddJSONQuery(cmd, func(_ *cobra.Command, args []string) (any, error) {
		root, err := os.OpenRoot(args[0])
		if err != nil {
			return nil, cmdkit.Fail("invalid_artifact", "Expected a readable factor run directory.")
		}
		defer root.Close()
		result, err := analyzeFactorRun(root.FS())
		if err != nil {
			if errors.Is(err, research.ErrBadRunManifest) {
				return nil, cmdkit.Fail("invalid_artifact", "DIR holds an unreadable or unsupported "+research.RunManifestFile+": "+err.Error())
			}
			if errors.Is(err, fs.ErrNotExist) {
				return nil, cmdkit.Fail("invalid_artifact", "Expected a factor run directory: "+research.RunManifestFile+" (or events.jsonl) inside DIR.")
			}
			return nil, cmdkit.Fail("invalid_artifact", "events.jsonl holds no readable factor evaluations.")
		}
		return result, nil
	})
	return cmd
}

// analyzeFactorRun reads the events stream of a factor run directory through its run-manifest.json (written by
// `research --out` and factor `backtest --out`), or by the legacy file names for a directory without one.
func analyzeFactorRun(source fs.FS) (*research.Analysis, error) {
	file, err := research.OpenRunEvents(source)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return research.AnalyzeEvaluationEvents(file)
}
