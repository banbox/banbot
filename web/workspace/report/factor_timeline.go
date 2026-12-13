package report

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormu"
)

// FactorPageSize is the number of decisions of one timeline page.
const FactorPageSize = 50

// factorPanelLimit bounds the panel rows of one decision.
const factorPanelLimit = 5000

// FactorDecision is one decision row of a factor run.
type FactorDecision struct {
	Line        int    `json:"line"`
	Time        int64  `json:"time"`
	PortfolioID string `json:"portfolioId"`
	snapshotID  string
}

// FactorTimeline is one page of the decisions of a factor run with the selected decision, its
// acceptance and the factor panel the decision saw.
type FactorTimeline struct {
	Decisions      []FactorDecision `json:"decisions"`
	More           bool             `json:"more"`
	Partial        bool             `json:"partial"`
	Resolved       json.RawMessage  `json:"resolved,omitempty"`
	Decision       json.RawMessage  `json:"decision,omitempty"`
	Acceptance     json.RawMessage  `json:"acceptance,omitempty"`
	Panel          []FactorPanelRow `json:"panel,omitempty"`
	Ambiguous      bool             `json:"ambiguous,omitempty"`
	PanelTruncated bool             `json:"panelTruncated,omitempty"`
}

// FactorPanelRow is one factor value of a decision panel.
type FactorPanelRow struct {
	SID      int32
	Column   string
	Value    json.RawMessage
	Validity string
}

type factorEvent struct {
	Kind, PortfolioID, SnapshotID string
	DecisionTime                  int64
	Spec                          *struct {
		StrategyID, AccountID, SnapshotID string
	}
	Portfolio *struct {
		ID   string `json:"id"`
		Spec struct {
			StrategyID, AccountID, SnapshotID string
		} `json:"spec"`
	}
}

func (e factorEvent) target(line int, result runner.Result) (FactorDecision, bool) {
	id := e.PortfolioID
	spec := e.Spec
	if e.Portfolio != nil {
		id, spec = e.Portfolio.ID, &e.Portfolio.Spec
	}
	if id == "" || spec == nil || spec.StrategyID != result.StrategyID || spec.AccountID != result.AccountID {
		return FactorDecision{}, false
	}
	return FactorDecision{Line: line, Time: e.DecisionTime, PortfolioID: id, snapshotID: spec.SnapshotID}, true
}

// JSONOutput writes complete rows, but an interrupted copy may have a broken
// tail or missing lines. Keep the readable records and signal the gap.
func scanFactorEvents(ctx context.Context, reader io.Reader, visit func(int, []byte, factorEvent)) (bool, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64<<10), 16<<20)
	partial := false
	for line := 1; scanner.Scan(); line++ {
		if err := ctx.Err(); err != nil {
			return partial, err
		}
		raw := scanner.Bytes()
		var event factorEvent
		if err := json.Unmarshal(raw, &event); err != nil {
			partial = true
			continue
		}
		visit(line, raw, event)
	}
	return partial, scanner.Err()
}

// ReadFactorTimeline reads a decision page from an events.jsonl stream; sharedPanel marks runs with
// several plans, whose panel rows cannot be attributed.
func ReadFactorTimeline(ctx context.Context, events io.ReadSeeker, result runner.Result, offset, selected int, sharedPanel bool) (FactorTimeline, error) {
	report := FactorTimeline{Decisions: []FactorDecision{}}
	var decision FactorDecision
	count := 0
	partial, err := scanFactorEvents(ctx, events, func(line int, raw []byte, event factorEvent) {
		switch event.Kind {
		case "decision", "allocation-decision":
			target, ok := event.target(line, result)
			if !ok {
				return
			}
			if count >= offset && len(report.Decisions) < FactorPageSize {
				report.Decisions = append(report.Decisions, target)
			} else if count >= offset {
				report.More = true
			}
			count++
			if line == selected {
				decision = target
				report.Decision = slices.Clone(raw)
			}
		case "target-accepted", "allocation-accepted", "execution":
			id := event.PortfolioID
			if event.Portfolio != nil {
				id = event.Portfolio.ID
			}
			if id != "" && id == decision.PortfolioID {
				report.Acceptance = slices.Clone(raw)
			}
		}
	})
	if err != nil {
		return report, err
	}
	report.Partial = partial
	if decision.snapshotID == "" {
		return report, nil
	}
	if _, err := events.Seek(0, io.SeekStart); err != nil {
		return report, err
	}
	type panelKey struct {
		sid    int32
		column string
	}
	seen := map[panelKey]FactorPanelRow{}
	_, err = scanFactorEvents(ctx, events, func(_ int, raw []byte, event factorEvent) {
		if event.Kind != "" || event.SnapshotID != decision.snapshotID || event.DecisionTime != decision.Time {
			return
		}
		var row FactorPanelRow
		if err := json.Unmarshal(raw, &row); err != nil || row.SID <= 0 || row.Column == "" || row.Value == nil {
			report.Partial = true
			return
		}
		// Panel rows carry snapshot identity, but lack a strategy or plan ID.
		// A run containing multiple plans cannot vouch for this snapshot's columns.
		if sharedPanel {
			report.Ambiguous = true
			return
		}
		key := panelKey{row.SID, row.Column}
		if previous, ok := seen[key]; ok {
			report.Ambiguous = report.Ambiguous || string(previous.Value) != string(row.Value) || previous.Validity != row.Validity
			return
		}
		if len(report.Panel) == factorPanelLimit {
			report.PanelTruncated = true
			return
		}
		seen[key] = row
		report.Panel = append(report.Panel, row)
	})
	if report.Ambiguous {
		report.Panel = nil
	}
	return report, err
}

// FactorTimeline reads a page of factor decisions of a finished backtest: offset skips decisions of
// the selected result, line selects the decision whose event line is shown in full.
func (l Layout) FactorTimeline(ctx context.Context, task *ormu.Task, result, offset, line int) (FactorTimeline, error) {
	if task.Mode != "backtest" || task.Status != ormu.BtStatusDone && task.Status != ormu.BtStatusFail {
		return FactorTimeline{}, ErrNotFound
	}
	taskDir, err := l.BaseDir(task)
	if err != nil {
		return FactorTimeline{}, err
	}
	root, rootDir, err := l.OpenBacktestRoot()
	if err != nil {
		return FactorTimeline{}, err
	}
	if root == nil {
		return FactorTimeline{}, ErrNotFound
	}
	defer root.Close()
	relative, err := filepath.Rel(rootDir, taskDir)
	if err != nil {
		return FactorTimeline{}, err
	}
	for _, dir := range []string{relative, filepath.Join(relative, "run")} {
		raw, err := root.ReadFile(filepath.Join(dir, "run.json"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return FactorTimeline{}, err
		}
		run, err := DecodeUnified(raw)
		if err != nil {
			return FactorTimeline{}, err
		}
		if result >= len(run.Results) || run.Results[result].Engine != config.EngineFactor {
			return FactorTimeline{}, ErrNotFound
		}
		events, err := root.Open(filepath.Join(dir, "events.jsonl"))
		if os.IsNotExist(err) {
			return FactorTimeline{Decisions: []FactorDecision{}, Partial: true}, nil
		}
		if err != nil {
			return FactorTimeline{}, err
		}
		defer events.Close()
		info, err := events.Stat()
		if err != nil {
			return FactorTimeline{}, err
		}
		if !info.Mode().IsRegular() {
			return FactorTimeline{}, ErrNotFound
		}
		res := run.Results[result]
		sharedPanel := slices.ContainsFunc(run.Results, func(other runner.Result) bool {
			return other.Engine == config.EngineFactor && other.Manifest.FactorPlanHash != res.Manifest.FactorPlanHash
		})
		timeline, err := ReadFactorTimeline(ctx, events, res, offset, line, sharedPanel)
		if err != nil {
			return FactorTimeline{}, err
		}
		timeline.Resolved = readFactorResolved(root, dir, res)
		return timeline, nil
	}
	return FactorTimeline{}, ErrNotFound
}

func readFactorResolved(root *os.Root, dir string, result runner.Result) json.RawMessage {
	raw, err := root.ReadFile(filepath.Join(dir, "resolved.json"))
	if err != nil {
		return nil
	}
	var resolved struct {
		Version    int
		Strategies []json.RawMessage
	}
	if json.Unmarshal(raw, &resolved) != nil || resolved.Version != 1 {
		return nil
	}
	for _, strategy := range resolved.Strategies {
		var identity struct {
			Strategy struct{ Value string } `json:"strategy_id"`
			Account  struct{ Value string } `json:"account_id"`
		}
		if json.Unmarshal(strategy, &identity) == nil && identity.Strategy.Value == result.StrategyID && identity.Account.Value == result.AccountID {
			return strategy
		}
	}
	return nil
}
