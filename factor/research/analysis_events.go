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
	var incomplete []StrategyIncomplete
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
				Result completedResult
			}
			if err := json.Unmarshal(line, &event); err != nil {
				return nil, err
			}
			issues = append(issues, event.Result.Issues...)
			if event.Result.Incomplete > 0 {
				incomplete = append(incomplete, event.Result.strategyIncomplete())
			}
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
	out := &Analysis{SchemaVersion: AnalysisSchemaVersion, Quantiles: AnalysisQuantiles, Strategies: []StrategyAnalysis{}, Issues: issues, Incomplete: incomplete}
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

// completedResult is the part of a run-completed event's result (factor/runner.Result) the analysis reads.
type completedResult struct {
	StrategyID            string
	Decisions, Incomplete int
	Issues                []Issue
	IncompleteStreams     []struct {
		SID                           int32
		Source, TimeFrame             string
		Missing, Invalid              int
		FirstGridTime, LastGridTime   int64
		FoundEventTime, WantEventTime int64
	}
}

func (r completedResult) strategyIncomplete() StrategyIncomplete {
	out := StrategyIncomplete{StrategyID: r.StrategyID, Decisions: r.Decisions, Incomplete: r.Incomplete, Streams: []IncompleteStream{}}
	for _, s := range r.IncompleteStreams {
		out.Streams = append(out.Streams, IncompleteStream{SID: s.SID, Source: s.Source, Timeframe: s.TimeFrame,
			Missing: s.Missing, Invalid: s.Invalid, FirstGridMS: s.FirstGridTime, LastGridMS: s.LastGridTime,
			FoundEventMS: s.FoundEventTime, WantEventMS: s.WantEventTime})
	}
	return out
}
