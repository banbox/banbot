package tool

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/cli/cmdkit"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/spf13/cobra"
)

// FactorSnapshotSchemaVersion is the schema_version of FactorSnapshot. Adding a field does not bump it; renaming,
// removing or re-defining one does.
const FactorSnapshotSchemaVersion = 1

// Event line prefixes the snapshot reads: panel rows have no Kind (factor/research WritePanel).
var (
	panelRowPrefix           = []byte(`{"SnapshotID"`)
	decisionEventPrefix      = []byte(`{"Kind":"decision"`)
	evaluationEventPrefix    = []byte(`{"Kind":"evaluation"`)
	allocationDecisionPrefix = []byte(`{"Kind":"allocation-decision"`)
)

// FactorSnapshot is `tool factor-snapshot --json`: one decision of a finished factor run seen from the inside, per
// strategy. It is built only from what events.jsonl stores: the panel rows (factor value and validity per
// instrument and column), the decision event (target weights) and the evaluation reports of the decision.
//
// The events do NOT store the per-instrument label returns. Per instrument the snapshot therefore answers "which
// quantile, which target weight, what changed since the previous decision", and per quantile and decision the
// evaluation's aggregate "mean label return"; it cannot answer "what return did this instrument earn" or "how much
// of the IC or of a quantile's return came from this instrument".
type FactorSnapshot struct {
	SchemaVersion int `json:"schema_version"`
	// RequestedTime is --at in epoch milliseconds.
	RequestedTime int64 `json:"requested_time"`
	// Strategies holds one entry per strategy that has a decision at or before RequestedTime, ordered by id.
	Strategies []StrategySnapshot `json:"strategies"`
}

// StrategySnapshot is the chosen decision of one strategy (id "" for events written without a strategy id).
type StrategySnapshot struct {
	StrategyID string `json:"strategy_id"`
	// DecisionTime is the last decision of the strategy at or before the requested time; Exact tells whether it
	// equals the requested time.
	DecisionTime    int64  `json:"decision_time"`
	DecisionTimeUTC string `json:"decision_time_utc"`
	Exact           bool   `json:"exact"`
	// PreviousDecisionTime is the strategy's decision before this one (what weight_change compares against); null
	// for its first decision.
	PreviousDecisionTime *int64 `json:"previous_decision_time"`
	SnapshotID           string `json:"snapshot_id"`
	// Column is the factor column of the instruments (--column, else "score", else the only column).
	Column string `json:"column"`
	// Columns lists every column of the decision's panel rows.
	Columns []string `json:"columns"`
	// Quantiles is the number of buckets; QuantilesSource says where it came from: "evaluation" (the length of the
	// report's quantile_returns), "flag" (--quantiles) or "default".
	Quantiles       int    `json:"quantiles"`
	QuantilesSource string `json:"quantiles_source"`
	// WeightsAvailable is false when the decision event carries no target portfolio (an allocation-decision event
	// or a decision without a portfolio): weight, previous_weight and weight_change are then null.
	WeightsAvailable bool `json:"weights_available"`
	// Instruments is ordered by quantile descending (best first), then rank descending; instruments without a
	// valid factor value come last by sid. Union of the panel's instruments and the instruments with a target.
	Instruments []SnapshotInstrument `json:"instruments"`
	// QuantileSummary has one entry per quantile, lowest first. MeanReturn is the evaluation's mean label return
	// of the quantile (null when the label has not matured or no evaluation was written).
	QuantileSummary []SnapshotQuantile `json:"quantile_summary"`
	// Evaluation is the decision's evaluation of --label; null when no evaluation event matched.
	Evaluation *SnapshotEvaluation `json:"evaluation"`
}

// SnapshotInstrument is one instrument at the decision.
type SnapshotInstrument struct {
	SID int32 `json:"sid"`
	// FactorValue is null unless Validity is "valid"; Validity is the panel's state ("valid", "missing", "null",
	// "not-numeric", "non-finite", "warmup", "stale") or null when the instrument has no panel row.
	FactorValue *float64 `json:"factor_value"`
	Validity    *string  `json:"validity"`
	// Rank is the 1-based ascending position among the valid values (1 = lowest), ties by ascending sid, exactly
	// the order the evaluation buckets on. Quantile is the 1-based bucket (1 = lowest values), the evaluation's
	// i*quantiles/n rule. Both are null for an instrument without a valid value.
	Rank     *int `json:"rank"`
	Quantile *int `json:"quantile"`
	// Weight is the decision's target weight (0 for an instrument the portfolio does not hold); PreviousWeight the
	// previous decision's; WeightChange their difference. Null where the decision or its predecessor has no target
	// portfolio.
	Weight         *float64 `json:"weight"`
	PreviousWeight *float64 `json:"previous_weight"`
	WeightChange   *float64 `json:"weight_change"`
}

// SnapshotQuantile aggregates one quantile.
type SnapshotQuantile struct {
	Quantile int `json:"quantile"`
	// Members counts the instruments with a valid value in the quantile.
	Members    int      `json:"members"`
	MeanReturn *float64 `json:"mean_return"`
	// WeightSum and AbsWeightSum add the target weights of the members; null when weights are unavailable.
	WeightSum    *float64 `json:"weight_sum"`
	AbsWeightSum *float64 `json:"abs_weight_sum"`
}

// SnapshotEvaluation is the evaluation summary of one label at the decision; every number is null when
// unavailable.
type SnapshotEvaluation struct {
	Label string `json:"label"`
	// Labels lists the labels evaluated at this decision, sorted.
	Labels  []string `json:"labels"`
	Reports int      `json:"reports"`
	// AsOf is the latest evaluation time of the matched reports.
	AsOf  int64    `json:"as_of"`
	Pairs int      `json:"pairs"`
	IC    *float64 `json:"ic"`
	// RankIC, Monotonicity and QuantileReturns are those of the label; QuantileReturns follows quantile_summary.
	RankIC          *float64   `json:"rank_ic"`
	Monotonicity    *float64   `json:"monotonicity"`
	QuantileReturns []*float64 `json:"quantile_returns"`
	Expected        int        `json:"expected"`
	Valid           int        `json:"valid"`
	Coverage        float64    `json:"coverage"`
	// Missing counts the invalid instruments by validity name.
	Missing             map[string]int  `json:"missing"`
	TopQuantileTurnover float64         `json:"top_quantile_turnover"`
	RankAutocorrelation *float64        `json:"rank_autocorrelation"`
	LagIC               []SnapshotLag   `json:"lag_ic"`
	Groups              []SnapshotGroup `json:"groups"`
	// Layers is the layered portfolio rebalance at this decision; null when none (not enabled, or the decision
	// did not rebalance).
	Layers      *SnapshotLayers      `json:"layers"`
	Performance *SnapshotPerformance `json:"performance"`
}

// SnapshotLag is the IC of the factor frozen Lag decisions earlier.
type SnapshotLag struct {
	Lag    int      `json:"lag"`
	Pairs  int      `json:"pairs"`
	IC     *float64 `json:"ic"`
	RankIC *float64 `json:"rank_ic"`
}

// SnapshotGroup is the metrics inside one instrument group (sector, board...).
type SnapshotGroup struct {
	Group        string   `json:"group"`
	Unlabeled    bool     `json:"unlabeled"`
	Pairs        int      `json:"pairs"`
	IC           *float64 `json:"ic"`
	RankIC       *float64 `json:"rank_ic"`
	MeanReturn   *float64 `json:"mean_return"`
	FactorRank   *float64 `json:"factor_rank"`
	LongShort    *float64 `json:"long_short"`
	Contribution *float64 `json:"contribution"`
}

// SnapshotLayers is the rebalance of the quantile portfolios.
type SnapshotLayers struct {
	BeginAt   int64                `json:"begin_at"`
	EndAt     int64                `json:"end_at"`
	Quantiles []SnapshotLayerQuant `json:"quantiles"`
}

// SnapshotLayerQuant is one quantile portfolio of the rebalance (lowest quantile first).
type SnapshotLayerQuant struct {
	Members        int     `json:"members"`
	Missing        int     `json:"missing"`
	Gross          float64 `json:"gross"`
	OneWayTurnover float64 `json:"one_way_turnover"`
	Cost           float64 `json:"cost"`
}

// SnapshotPerformance is the decision's target portfolio result against the primary label.
type SnapshotPerformance struct {
	Label          string   `json:"label"`
	Kind           string   `json:"kind"`
	Gross          *float64 `json:"gross"`
	Net            *float64 `json:"net"`
	OneWayTurnover float64  `json:"one_way_turnover"`
	Costs          float64  `json:"costs"`
}

// NewFactorSnapshot is `tool factor-snapshot DIR --at TIME`.
func NewFactorSnapshot() *cobra.Command {
	cmd := &cobra.Command{Use: "factor-snapshot DIR", Short: "one decision of a finished factor run: per-instrument factor value, rank, quantile and target weight, with the decision's evaluation", Args: cobra.ExactArgs(1)}
	cmd.Flags().String("at", "", "decision time (epoch ms, 2006-01-02, 2006-01-02 15:04[:05] UTC or RFC3339); the last decision at or before it is used")
	cmd.Flags().String("column", "", "factor column (default score, else the only column)")
	cmd.Flags().String("label", "", "label of the evaluation summary (default the primary label)")
	cmd.Flags().String("strategy", "", "strategy id (default every strategy of the run)")
	cmd.Flags().Int("quantiles", 0, "quantile count when the decision has no evaluation (default 5)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		at, _ := cmd.Flags().GetString("at")
		if strings.TrimSpace(at) == "" {
			return nil, cmdkit.Fail("invalid_arguments", "--at TIME is required.")
		}
		atMS, err := btime.ParseTimeMS(at)
		if err != nil {
			return nil, cmdkit.Fail("invalid_arguments", "--at is not a time: "+err.Error())
		}
		opts := snapshotOptions{AtMS: atMS}
		opts.Column, _ = cmd.Flags().GetString("column")
		opts.Label, _ = cmd.Flags().GetString("label")
		opts.Strategy, _ = cmd.Flags().GetString("strategy")
		opts.Quantiles, _ = cmd.Flags().GetInt("quantiles")
		if err := research.ValidateQuantiles(opts.Quantiles); err != nil {
			return nil, cmdkit.Fail("invalid_arguments", err.Error())
		}
		root, err := os.OpenRoot(args[0])
		if err != nil {
			return nil, cmdkit.Fail("invalid_artifact", "Expected a readable factor run directory.")
		}
		defer root.Close()
		result, err := snapshotFactorRun(root.FS(), opts)
		if err != nil {
			var q *cmdkit.QueryError
			switch {
			case errors.As(err, &q):
				return nil, err
			case errors.Is(err, research.ErrBadRunManifest):
				return nil, cmdkit.Fail("invalid_artifact", "DIR holds an unreadable or unsupported "+research.RunManifestFile+": "+err.Error())
			case errors.Is(err, fs.ErrNotExist):
				return nil, cmdkit.Fail("invalid_artifact", "Expected a factor run directory: "+research.RunManifestFile+" (or events.jsonl) inside DIR.")
			}
			return nil, cmdkit.Fail("invalid_artifact", "events.jsonl is not readable: "+err.Error())
		}
		return result, nil
	})
	return cmd
}

type snapshotOptions struct {
	AtMS                    int64
	Column, Label, Strategy string
	Quantiles               int
}

// snapshotDecision is the part of a decision / allocation-decision event the snapshot reads.
type snapshotDecision struct {
	Kind         string
	StrategyID   string // of a decision without a portfolio
	DecisionTime int64
	Spec         *snapshotSpec
	Portfolio    *struct{ Spec snapshotSpec }
	Targets      map[int32]float64
}

type snapshotSpec struct{ StrategyID, SnapshotID string }

func (d snapshotDecision) spec() snapshotSpec {
	switch {
	case d.Spec != nil:
		return *d.Spec
	case d.Portfolio != nil:
		return d.Portfolio.Spec
	}
	return snapshotSpec{StrategyID: d.StrategyID}
}

// snapshotPick is the chosen decision time of one strategy and its predecessor.
type snapshotPick struct {
	at, prev       int64
	hasAt, hasPrev bool
}

type panelRow struct {
	SnapshotID   string
	DecisionTime int64
	SID          int32
	Column       string
	Value        *float64
	Validity     fcore.Validity
}

type snapshotWork struct {
	pick     snapshotPick
	snapshot string
	rows     []panelRow
	targets  map[int32]float64 // nil: the decision has no target portfolio
	prev     map[int32]float64
	reports  []evalReport
}

type evalReport struct {
	strategy string
	report   research.Report
}

// snapshotFactorRun streams the events twice: the first pass only finds, per strategy, the last decision at or
// before the requested time and its predecessor; the second keeps the panel rows, targets and evaluation reports
// of just those decisions. Memory is bounded by one decision (plus its predecessor's targets) per strategy.
func snapshotFactorRun(source fs.FS, opts snapshotOptions) (*FactorSnapshot, error) {
	picks, untagged, err := pickSnapshotDecisions(source, opts.AtMS)
	if err != nil {
		return nil, err
	}
	if opts.Strategy != "" {
		pick, ok := picks[opts.Strategy]
		if !ok {
			ids := slices.Sorted(maps.Keys(picks))
			return nil, cmdkit.Fail("unknown_strategy", fmt.Sprintf("No decision of strategy %q at or before %s; strategies with one: %q.", opts.Strategy, utcTime(opts.AtMS), ids))
		}
		picks = map[string]*snapshotPick{opts.Strategy: pick}
	}
	for id, pick := range picks {
		if !pick.hasAt {
			delete(picks, id)
		}
	}
	if len(picks) == 0 {
		return nil, cmdkit.Fail("no_decision", "The run has no decision at or before "+utcTime(opts.AtMS)+".")
	}
	work, err := collectSnapshotWork(source, picks, untagged)
	if err != nil {
		return nil, err
	}
	out := &FactorSnapshot{SchemaVersion: FactorSnapshotSchemaVersion, RequestedTime: opts.AtMS, Strategies: []StrategySnapshot{}}
	panels := 0
	for _, id := range slices.Sorted(maps.Keys(work)) {
		if len(work[id].rows) > 0 {
			panels++
		}
	}
	if panels == 0 {
		return nil, cmdkit.Fail("no_panel", "events.jsonl holds no panel rows for the chosen decision: the run was written with research.panel: none. Rerun without it (research: {panel: all}) to inspect decisions.")
	}
	for _, id := range slices.Sorted(maps.Keys(work)) {
		w := work[id]
		if len(w.rows) == 0 {
			continue // another strategy of the run kept its panel; this one wrote none
		}
		s, err := buildStrategySnapshot(id, w, opts)
		if err != nil {
			return nil, err
		}
		out.Strategies = append(out.Strategies, s)
	}
	return out, nil
}

func utcTime(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.RFC3339) }

func openEventsReader(source fs.FS) (*bufio.Reader, func(), error) {
	file, err := research.OpenRunEvents(source)
	if err != nil {
		return nil, nil, err
	}
	return bufio.NewReaderSize(file, 1<<20), func() { file.Close() }, nil
}

// forEachLine calls fn with every event line; the slice is only valid inside the call.
func forEachLine(reader *bufio.Reader, fn func(line []byte) error) error {
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			if err := fn(line); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

func isDecisionLine(line []byte) bool {
	return bytes.HasPrefix(line, decisionEventPrefix) || bytes.HasPrefix(line, allocationDecisionPrefix)
}

func (p *snapshotPick) add(t int64) {
	switch {
	case !p.hasAt || t > p.at:
		p.prev, p.hasPrev = p.at, p.hasAt
		p.at, p.hasAt = t, true
	case t < p.at && (!p.hasPrev || t > p.prev):
		p.prev, p.hasPrev = t, true
	}
}

// pickSnapshotDecisions also returns the strategy that owns the decisions without a strategy id: runs written before
// the id was added to decisions without a portfolio name it only at a rebalance. "" when the run has several.
func pickSnapshotDecisions(source fs.FS, at int64) (map[string]*snapshotPick, string, error) {
	reader, closeFn, err := openEventsReader(source)
	if err != nil {
		return nil, "", err
	}
	defer closeFn()
	picks := make(map[string]*snapshotPick)
	err = forEachLine(reader, func(line []byte) error {
		if !isDecisionLine(line) {
			return nil
		}
		var d snapshotDecision
		if err := json.Unmarshal(line, &d); err != nil {
			return err
		}
		id := d.spec().StrategyID
		p := picks[id]
		if p == nil {
			p = &snapshotPick{}
			picks[id] = p
		}
		if d.DecisionTime <= at {
			p.add(d.DecisionTime)
		}
		return nil
	})
	anonymous := picks[""]
	if err != nil || anonymous == nil || len(picks) != 2 {
		return picks, "", err
	}
	delete(picks, "")
	owner := ""
	for id, p := range picks {
		owner = id
		if anonymous.hasAt {
			p.add(anonymous.at)
		}
		if anonymous.hasPrev {
			p.add(anonymous.prev)
		}
	}
	return picks, owner, nil
}

func collectSnapshotWork(source fs.FS, picks map[string]*snapshotPick, untagged string) (map[string]*snapshotWork, error) {
	reader, closeFn, err := openEventsReader(source)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	work := make(map[string]*snapshotWork, len(picks))
	needles := map[int64][]byte{} // decision time -> `"DecisionTime":T,` of the panel rows and reports to keep
	for id, p := range picks {
		work[id] = &snapshotWork{pick: *p}
		needles[p.at] = []byte(`"DecisionTime":` + strconv.FormatInt(p.at, 10) + `,`)
	}
	pending := map[int64][]panelRow{}
	var reports []evalReport
	err = forEachLine(reader, func(line []byte) error {
		switch {
		case bytes.HasPrefix(line, panelRowPrefix):
			for t, needle := range needles {
				if bytes.Contains(line, needle) {
					var row panelRow
					if err := json.Unmarshal(line, &row); err != nil {
						return err
					}
					if row.DecisionTime == t {
						pending[t] = append(pending[t], row)
					}
					break
				}
			}
		case isDecisionLine(line):
			var d snapshotDecision
			if err := json.Unmarshal(line, &d); err != nil {
				return err
			}
			spec := d.spec()
			if spec.StrategyID == "" {
				spec.StrategyID = untagged
			}
			w := work[spec.StrategyID]
			if w == nil {
				delete(pending, d.DecisionTime) // the rows right before the decision are its own
				return nil
			}
			weighted := d.Kind == "decision" && d.Spec != nil
			switch d.DecisionTime {
			case w.pick.at:
				w.snapshot = spec.SnapshotID
				// the rows of this decision are the ones written right before it with the same snapshot
				kept := pending[d.DecisionTime][:0]
				for _, row := range pending[d.DecisionTime] {
					if spec.SnapshotID == "" || row.SnapshotID == spec.SnapshotID {
						w.rows = append(w.rows, row)
					} else {
						kept = append(kept, row)
					}
				}
				pending[d.DecisionTime] = kept
				if weighted {
					w.targets = d.Targets
					if w.targets == nil {
						w.targets = map[int32]float64{}
					}
				}
			case w.pick.prev:
				if w.pick.hasPrev && weighted {
					w.prev = d.Targets
					if w.prev == nil {
						w.prev = map[int32]float64{}
					}
				}
			}
		case bytes.HasPrefix(line, evaluationEventPrefix):
			for _, needle := range needles {
				if bytes.Contains(line, needle) {
					var event struct {
						StrategyID string
						Report     research.Report
					}
					if err := json.Unmarshal(line, &event); err != nil {
						return err
					}
					if _, ok := needles[event.Report.DecisionTime]; ok {
						reports = append(reports, evalReport{event.StrategyID, event.Report})
					}
					break
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, w := range work {
		for _, r := range reports {
			if r.report.DecisionTime == w.pick.at {
				w.reports = append(w.reports, r)
			}
		}
	}
	// a report belongs to a strategy when its tag matches (untagged events match any) and so does the snapshot
	for id, w := range work {
		kept := w.reports[:0]
		for _, r := range w.reports {
			if (r.strategy == "" || r.strategy == id) && (r.report.SnapshotID == "" || w.snapshot == "" || r.report.SnapshotID == w.snapshot) {
				kept = append(kept, r)
			}
		}
		w.reports = kept
	}
	return work, nil
}

func fptr(v float64) *float64 {
	if !stats.IsFinite(v) {
		return nil
	}
	return &v
}

func numberPtr(n fcore.Numeric) *float64 {
	if n.Validity != fcore.Valid {
		return nil
	}
	return fptr(n.Value)
}

func buildStrategySnapshot(id string, w *snapshotWork, opts snapshotOptions) (StrategySnapshot, error) {
	columns := map[string]bool{}
	for _, row := range w.rows {
		columns[row.Column] = true
	}
	names := slices.Sorted(maps.Keys(columns))
	column := opts.Column
	switch {
	case column != "":
		if !columns[column] {
			return StrategySnapshot{}, cmdkit.Fail("unknown_column", fmt.Sprintf("Strategy %q has no panel column %q; columns: %q.", id, column, names))
		}
	case columns["score"]:
		column = "score"
	case len(names) == 1:
		column = names[0]
	default:
		return StrategySnapshot{}, cmdkit.Fail("ambiguous_column", fmt.Sprintf("Strategy %q has several panel columns, pick one with --column: %q.", id, names))
	}
	values := make(map[int32]fcore.Numeric)
	validity := make(map[int32]fcore.Validity)
	for _, row := range w.rows {
		if row.Column != column {
			continue
		}
		validity[row.SID] = row.Validity
		if row.Value != nil && row.Validity == fcore.Valid {
			values[row.SID] = fcore.Numeric{Value: *row.Value, Validity: fcore.Valid}
		}
	}
	// Numbers and quantile count of the evaluation first: the quantile count follows the report's.
	eval, quantileReturns := buildSnapshotEvaluation(w.reports, column, opts.Label)
	quantiles, source := opts.Quantiles, "flag"
	switch {
	case len(quantileReturns) > 0:
		quantiles, source = len(quantileReturns), "evaluation"
	case quantiles == 0:
		quantiles, source = research.AnalysisQuantiles, "default"
	}
	ordered := research.OrderedValid(values)
	rank := make(map[int32]int, len(ordered))
	quantile := make(map[int32]int, len(ordered))
	for i, sid := range ordered {
		rank[sid] = i + 1
		quantile[sid] = research.QuantileBucket(i, len(ordered), quantiles) + 1
	}
	sidSet := map[int32]bool{}
	for sid := range validity {
		sidSet[sid] = true
	}
	for sid := range w.targets {
		sidSet[sid] = true
	}
	weighted := w.targets != nil
	s := StrategySnapshot{
		StrategyID: id, DecisionTime: w.pick.at, DecisionTimeUTC: utcTime(w.pick.at), Exact: w.pick.at == opts.AtMS,
		SnapshotID: w.snapshot, Column: column, Columns: names, Quantiles: quantiles, QuantilesSource: source,
		WeightsAvailable: weighted, Instruments: make([]SnapshotInstrument, 0, len(sidSet)), Evaluation: eval,
	}
	if w.pick.hasPrev {
		t := w.pick.prev
		s.PreviousDecisionTime = &t
	}
	sums, abs := make([]float64, quantiles), make([]float64, quantiles)
	members := make([]int, quantiles)
	for _, sid := range slices.Sorted(maps.Keys(sidSet)) {
		in := SnapshotInstrument{SID: sid}
		if v, ok := validity[sid]; ok {
			name := v.String()
			in.Validity = &name
		}
		if n, ok := values[sid]; ok {
			in.FactorValue = fptr(n.Value)
		}
		if r, ok := rank[sid]; ok {
			q := quantile[sid]
			in.Rank, in.Quantile = &r, &q
			members[q-1]++
		}
		if weighted {
			wt := w.targets[sid]
			in.Weight = &wt
			if in.Quantile != nil {
				sums[*in.Quantile-1] += wt
				abs[*in.Quantile-1] += math.Abs(wt)
			}
			if w.prev != nil {
				old := w.prev[sid]
				change := w.targets[sid] - old
				in.PreviousWeight, in.WeightChange = &old, fptr(change)
			}
		}
		s.Instruments = append(s.Instruments, in)
	}
	sort.SliceStable(s.Instruments, func(i, j int) bool {
		a, b := s.Instruments[i], s.Instruments[j]
		switch {
		case (a.Rank == nil) != (b.Rank == nil):
			return a.Rank != nil
		case a.Rank != nil && *a.Rank != *b.Rank:
			return *a.Rank > *b.Rank
		}
		return a.SID < b.SID
	})
	s.QuantileSummary = make([]SnapshotQuantile, quantiles)
	for q := range s.QuantileSummary {
		sq := SnapshotQuantile{Quantile: q + 1, Members: members[q]}
		if q < len(quantileReturns) {
			sq.MeanReturn = quantileReturns[q]
		}
		if weighted {
			sq.WeightSum, sq.AbsWeightSum = fptr(sums[q]), fptr(abs[q])
		}
		s.QuantileSummary[q] = sq
	}
	return s, nil
}

// buildSnapshotEvaluation merges the reports of one decision (one per matured label horizon) into the summary of
// one label of the column, and returns that label's quantile returns.
func buildSnapshotEvaluation(reports []evalReport, column, label string) (*SnapshotEvaluation, []*float64) {
	var matched []research.Report
	for _, r := range reports {
		if _, ok := r.report.Columns[column]; ok {
			matched = append(matched, r.report)
		}
	}
	if len(matched) == 0 {
		return nil, nil
	}
	labelSet := map[string]bool{}
	for _, r := range matched {
		for name := range r.Columns[column].Labels {
			labelSet[name] = true
		}
	}
	names := slices.Sorted(maps.Keys(labelSet))
	if label == "" {
		for _, r := range matched {
			if p := r.Performance.Label; labelSet[p] {
				label = p
				break
			}
		}
		if label == "" && len(names) > 0 {
			label = names[0]
		}
	}
	slices.SortFunc(matched, func(a, b research.Report) int { return int(a.AsOf - b.AsOf) })
	ev := &SnapshotEvaluation{Label: label, Labels: names, Reports: len(matched)}
	var quantileReturns []*float64
	for _, r := range matched {
		ev.AsOf = max(ev.AsOf, r.AsOf)
		col := r.Columns[column]
		ev.Expected, ev.Valid, ev.Coverage = col.Expected, col.Valid, col.Coverage
		ev.Missing = map[string]int{}
		for v, n := range col.Missing {
			ev.Missing[v.String()] = n
		}
		ev.TopQuantileTurnover = col.TopQuintileTurnover
		ev.RankAutocorrelation = numberPtr(col.RankAutocorrelation)
		if lm, ok := col.Labels[label]; ok {
			ev.Pairs, ev.IC, ev.RankIC, ev.Monotonicity = lm.Pairs, numberPtr(lm.IC), numberPtr(lm.RankIC), numberPtr(lm.Monotonicity)
			quantileReturns = make([]*float64, len(lm.QuintileReturns))
			for i, n := range lm.QuintileReturns {
				quantileReturns[i] = numberPtr(n)
			}
			ev.QuantileReturns = quantileReturns
			ev.LagIC, ev.Groups, ev.Layers = []SnapshotLag{}, []SnapshotGroup{}, nil
			for _, l := range lm.LagIC {
				ev.LagIC = append(ev.LagIC, SnapshotLag{l.Lag, l.Pairs, numberPtr(l.IC), numberPtr(l.RankIC)})
			}
			for _, g := range lm.Groups {
				ev.Groups = append(ev.Groups, SnapshotGroup{g.Group, g.Unlabeled, g.Pairs, numberPtr(g.IC), numberPtr(g.RankIC), numberPtr(g.MeanReturn), numberPtr(g.FactorRank), numberPtr(g.LongShort), numberPtr(g.Contribution)})
			}
			if lm.Layers != nil {
				layers := &SnapshotLayers{BeginAt: lm.Layers.BeginAt, EndAt: lm.Layers.EndAt, Quantiles: []SnapshotLayerQuant{}}
				for _, q := range lm.Layers.Quantiles {
					layers.Quantiles = append(layers.Quantiles, SnapshotLayerQuant{q.Members, q.Missing, q.Gross, q.OneWayTurnover, q.Cost})
				}
				ev.Layers = layers
			}
			if p := r.Performance; p.Label == label {
				ev.Performance = &SnapshotPerformance{Label: p.Label, Kind: string(p.Kind), Gross: numberPtr(p.Gross), Net: numberPtr(p.Net), OneWayTurnover: p.OneWayTurnover, Costs: p.Costs}
			}
		}
	}
	if ev.LagIC == nil {
		ev.LagIC, ev.Groups = []SnapshotLag{}, []SnapshotGroup{}
	}
	return ev, quantileReturns
}
