// Package screen is the stock-selection funnel: conditions, then a ranking, then the top N, evaluated on the
// columns of a factor decision frame. The conditions and the ranking are ordinary factor expressions (factor/expr,
// including member / in_index / has_flag and the fin.* fields), compiled into the plan of the factor policy as
// extra output columns, so a screen sees exactly the point-in-time data the policy itself sees: nothing that was
// not visible at the decision time, and instruments without data (not yet listed, delisted) have invalid values
// and fall out of the first step that reads them.
package screen

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strings"

	fcore "github.com/banbox/banbot/factor/core"
)

// SchemaVersion is the schema_version of Report, the funnel result of one decision (`screen --json`, the
// `screen-funnel` decision diagnostic). Adding a field does not bump it.
const SchemaVersion = 1

// Kinds of StepReport.
const (
	KindCandidates = "candidates" // the instruments entering the funnel
	KindFilter     = "filter"     // a condition: keeps the instruments whose expression is valid and > 0
	KindRank       = "rank"       // the ranking and the cut to the top N
)

// DiagnosticCode is the Code of the decision diagnostic carrying the Report of that decision.
const DiagnosticCode = "screen-funnel"

// ColumnPrefix starts the plan output column of every step; RankColumn is the ranking column.
const (
	ColumnPrefix = "screen_"
	RankColumn   = ColumnPrefix + "rank"
)

// MaxSteps bounds the conditions of one funnel.
const MaxSteps = 32

// Step is one condition: Expr is a factor expression, an instrument passes when its value is valid and > 0
// (a comparison yields 1 or 0, so `ts.sma(volume, 20) > 1e6` is a condition as written).
type Step struct {
	Name string
	Expr string
}

// Rank orders the instruments that passed every condition by Expr (Order desc, the default, keeps the highest
// values) and Top keeps the first Top of them.
type Rank struct {
	Expr  string
	Order string
}

// Definition is the funnel of a factor policy (`run_policy[].factor.screen`).
type Definition struct {
	Steps []Step
	Rank  *Rank
	// Top is the number of instruments kept after the ranking; it requires Rank.
	Top int
	// Detail lists the surviving instruments after every step in the report; without it only the counts and the
	// final selection are reported.
	Detail bool
}

var stepName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// Validate checks the definition (names, expressions present, ranking and top together). Expression syntax is
// checked when the plan compiles.
func (d Definition) Validate() error {
	if len(d.Steps) == 0 && d.Rank == nil {
		return errors.New("screen: declare steps or rank + top")
	}
	if len(d.Steps) > MaxSteps {
		return fmt.Errorf("screen: at most %d steps", MaxSteps)
	}
	seen := map[string]bool{}
	for i, s := range d.Steps {
		if !stepName.MatchString(s.Name) {
			return fmt.Errorf("screen.steps[%d].name %q must match %s", i, s.Name, stepName)
		}
		if s.Name == "rank" || seen[s.Name] {
			return fmt.Errorf("screen.steps[%d].name %q is reserved or repeated", i, s.Name)
		}
		seen[s.Name] = true
		if strings.TrimSpace(s.Expr) == "" {
			return fmt.Errorf("screen.steps[%d].expr is required", i)
		}
	}
	if (d.Rank == nil) != (d.Top == 0) {
		return errors.New("screen: rank and top come together")
	}
	if d.Top < 0 {
		return errors.New("screen: top must be positive")
	}
	if d.Rank != nil {
		if strings.TrimSpace(d.Rank.Expr) == "" {
			return errors.New("screen.rank.expr is required")
		}
		if o := d.Rank.Order; o != "" && o != "asc" && o != "desc" {
			return fmt.Errorf("screen.rank.order must be asc or desc, got %q", o)
		}
	}
	return nil
}

// Outputs are the plan output columns the funnel adds (column -> expression).
func (d Definition) Outputs() map[string]string {
	out := make(map[string]string, len(d.Steps)+1)
	for _, s := range d.Steps {
		out[ColumnPrefix+s.Name] = s.Expr
	}
	if d.Rank != nil {
		out[RankColumn] = d.Rank.Expr
	}
	return out
}

// Columns lists the output column names in funnel order.
func (d Definition) Columns() []string {
	cols := make([]string, 0, len(d.Steps)+1)
	for _, s := range d.Steps {
		cols = append(cols, ColumnPrefix+s.Name)
	}
	if d.Rank != nil {
		cols = append(cols, RankColumn)
	}
	return cols
}

// StepReport is the state of the funnel after one step.
type StepReport struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	Expr string `json:"expr,omitempty"`
	// Remaining is the number of instruments left after the step; Dropped how many it removed, of which Invalid
	// had no valid value (no data yet, delisted, warm-up).
	Remaining int `json:"remaining"`
	Dropped   int `json:"dropped"`
	Invalid   int `json:"invalid"`
	// SIDs are the instruments left after the step, ascending (rank order after the rank step); Definition.Detail only.
	SIDs []int32 `json:"sids,omitempty"`
}

// Report is the funnel of one decision.
type Report struct {
	SchemaVersion int          `json:"schema_version"`
	DecisionTime  int64        `json:"decision_time"`
	Steps         []StepReport `json:"steps"`
	// Selected are the instruments the funnel keeps: in rank order when the funnel ranks, else ascending.
	Selected []int32 `json:"selected"`
}

func usable(n fcore.Numeric) bool {
	return n.Validity == fcore.Valid && !math.IsNaN(n.Value) && !math.IsInf(n.Value, 0)
}

// Apply runs the funnel over candidates with the step columns of frame. It is a pure function of its inputs.
func Apply(d Definition, frame fcore.Frame, candidates []int32) Report {
	alive := slices.Clone(candidates)
	slices.Sort(alive)
	alive = slices.Compact(alive)
	report := Report{SchemaVersion: SchemaVersion, DecisionTime: frame.DecisionTime, Steps: []StepReport{}}
	note := func(name, kind, expr string, before, invalid int) {
		s := StepReport{Name: name, Kind: kind, Expr: expr, Remaining: len(alive), Dropped: before - len(alive), Invalid: invalid}
		if d.Detail {
			s.SIDs = slices.Clone(alive)
		}
		report.Steps = append(report.Steps, s)
	}
	note("candidates", KindCandidates, "", len(alive), 0)
	for _, step := range d.Steps {
		column := frame.Values[ColumnPrefix+step.Name]
		before, invalid := len(alive), 0
		kept := alive[:0:0]
		for _, sid := range alive {
			n := column[sid]
			switch {
			case !usable(n):
				invalid++
			case n.Value > 0:
				kept = append(kept, sid)
			}
		}
		alive = kept
		note(step.Name, KindFilter, step.Expr, before, invalid)
	}
	if d.Rank != nil {
		column := frame.Values[RankColumn]
		before, invalid := len(alive), 0
		type ranked struct {
			sid   int32
			value float64
		}
		var items []ranked
		for _, sid := range alive {
			n := column[sid]
			if !usable(n) {
				invalid++
				continue
			}
			items = append(items, ranked{sid, n.Value})
		}
		asc := d.Rank.Order == "asc"
		sort.SliceStable(items, func(i, j int) bool {
			if items[i].value != items[j].value {
				return (items[i].value < items[j].value) == asc
			}
			return items[i].sid < items[j].sid
		})
		if len(items) > d.Top {
			items = items[:d.Top]
		}
		alive = alive[:0:0]
		for _, it := range items {
			alive = append(alive, it.sid)
		}
		note("rank", KindRank, d.Rank.Expr, before, invalid)
	}
	report.Selected = slices.Clone(alive)
	if report.Selected == nil {
		report.Selected = []int32{}
	}
	return report
}
