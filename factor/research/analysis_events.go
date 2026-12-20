package research

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"sort"
)

// evaluationEventPrefix starts every evaluation line of an events stream (factor/runner JSONOutput.Evaluation).
var evaluationEventPrefix = []byte(`{"Kind":"evaluation"`)

// runCompletedEventPrefix starts the run-completed line of a strategy; its result carries the typed run issues.
var runCompletedEventPrefix = []byte(`{"Kind":"run-completed"`)

// AnalyzeEvaluationEvents reads the evaluation events of an events.jsonl stream, grouped by strategy id in order
// of first appearance sorted by id, and builds the Analysis. A run without any evaluation (no labels) yields an
// empty strategy list.
func AnalyzeEvaluationEvents(r io.Reader) (*Analysis, error) {
	reports := make(map[string][]Report)
	issues := []Issue{}
	reader := bufio.NewReaderSize(r, 1<<20)
	for {
		line, readErr := reader.ReadBytes('\n')
		if bytes.HasPrefix(line, evaluationEventPrefix) {
			var event struct {
				StrategyID string
				Report     Report
			}
			if err := json.Unmarshal(line, &event); err != nil {
				return nil, err
			}
			reports[event.StrategyID] = append(reports[event.StrategyID], event.Report)
		}
		if bytes.HasPrefix(line, runCompletedEventPrefix) {
			var event struct {
				Result struct{ Issues []Issue }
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
	out := &Analysis{SchemaVersion: AnalysisSchemaVersion, Quantiles: AnalysisQuantiles, Strategies: []StrategyAnalysis{}, Issues: issues}
	for _, id := range ids {
		analysis, err := BuildStrategyAnalysis(id, reports[id])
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
