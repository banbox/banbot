package tool

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"sort"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/factor/research"
	"github.com/spf13/cobra"
)

// evaluationEventPrefix starts every evaluation line of events.jsonl (factor/runner JSONOutput.Evaluation).
var evaluationEventPrefix = []byte(`{"Kind":"evaluation"`)

// runCompletedEventPrefix starts the run-completed line of a strategy; its result carries the typed run issues.
var runCompletedEventPrefix = []byte(`{"Kind":"run-completed"`)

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
	return analyzeEvaluationEvents(file)
}

// analyzeEvaluationEvents reads the evaluation events of an events.jsonl stream, grouped by strategy id in order
// of first appearance sorted by id, and builds the Analysis. A run without any evaluation (no labels) yields an
// empty strategy list.
func analyzeEvaluationEvents(r io.Reader) (*research.Analysis, error) {
	reports := make(map[string][]research.Report)
	issues := []research.Issue{}
	reader := bufio.NewReaderSize(r, 1<<20)
	for {
		line, readErr := reader.ReadBytes('\n')
		if bytes.HasPrefix(line, evaluationEventPrefix) {
			var event struct {
				StrategyID string
				Report     research.Report
			}
			if err := json.Unmarshal(line, &event); err != nil {
				return nil, err
			}
			reports[event.StrategyID] = append(reports[event.StrategyID], event.Report)
		}
		if bytes.HasPrefix(line, runCompletedEventPrefix) {
			var event struct {
				Result struct{ Issues []research.Issue }
			}
			if err := json.Unmarshal(line, &event); err != nil {
				return nil, err
			}
			issues = append(issues, event.Result.Issues...)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	ids := make([]string, 0, len(reports))
	for id := range reports {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := &research.Analysis{SchemaVersion: research.AnalysisSchemaVersion, Quantiles: research.AnalysisQuantiles, Strategies: []research.StrategyAnalysis{}, Issues: issues}
	for _, id := range ids {
		analysis, err := research.BuildStrategyAnalysis(id, reports[id])
		if err != nil {
			return nil, err
		}
		out.Strategies = append(out.Strategies, analysis)
		// strategies may use different counts: each label's quantile_means has its own length, this is the first one's
		if len(out.Strategies) == 1 {
			out.Quantiles = analysis.QuantileCount()
		}
	}
	return out, nil
}
