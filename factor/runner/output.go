package runner

import (
	"encoding/json"
	"io"
	"sort"

	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
)

// JSONOutput streams panels and scalar diagnostics; it never builds a cube.
type JSONOutput struct {
	Writer io.Writer
	SIDs   []int32
	// NoPanel skips the per-decision panel rows (instruments x columns). Event lines are unchanged; the
	// evaluation Summary is computed by the runner's accumulator and does not read written rows.
	NoPanel bool
	// StrategyID tags the evaluation events so that `tool factor-analysis` can tell the strategies of one
	// events.jsonl apart; empty omits the field.
	StrategyID string
}

func (o *JSONOutput) Decision(f fcore.Frame, p *fportfolio.TargetPortfolio, d []fportfolio.Diagnostic) error {
	columns := make([]string, 0, len(f.Values))
	for name := range f.Values {
		columns = append(columns, name)
	}
	sort.Strings(columns)
	if err := o.writePanel(f, columns); err != nil {
		return err
	}
	event := struct {
		Kind         string
		DecisionTime int64
		Diagnostics  []fportfolio.Diagnostic
		PortfolioID  string
		Spec         *fportfolio.PortfolioSpec
		Targets      map[int32]float64
	}{Kind: "decision", DecisionTime: f.DecisionTime, Diagnostics: d}
	if p != nil {
		s := p.Spec()
		event.Spec = &s
		event.PortfolioID = p.ID()
		event.Targets = p.Targets()
	}
	return json.NewEncoder(o.Writer).Encode(event)
}
func (o *JSONOutput) Evaluation(r research.Report) error {
	return json.NewEncoder(o.Writer).Encode(struct {
		Kind       string
		StrategyID string `json:",omitempty"`
		Report     research.Report
	}{"evaluation", o.StrategyID, r})
}
func (o *JSONOutput) Executed(p *fportfolio.TargetPortfolio, s backtest.State, at int64) error {
	return o.TargetAccepted(p, s, at)
}
func (o *JSONOutput) TargetAccepted(p *fportfolio.TargetPortfolio, s backtest.State, at int64) error {
	return json.NewEncoder(o.Writer).Encode(struct {
		Kind, PortfolioID string
		AtMS              int64
		Book              backtest.State
	}{"target-accepted", p.ID(), at, s})
}

func (o *JSONOutput) DecisionAllocation(f fcore.Frame, p *fportfolio.PortfolioTarget, d []fportfolio.Diagnostic) error {
	columns := make([]string, 0, len(f.Values))
	for name := range f.Values {
		columns = append(columns, name)
	}
	sort.Strings(columns)
	if err := o.writePanel(f, columns); err != nil {
		return err
	}
	owner := ""
	if p == nil { // not a rebalance: nothing else in the event names the strategy
		owner = o.StrategyID
	}
	return json.NewEncoder(o.Writer).Encode(struct {
		Kind         string
		Version      int
		StrategyID   string `json:",omitempty"`
		DecisionTime int64
		Diagnostics  []fportfolio.Diagnostic
		Portfolio    *fportfolio.PortfolioTarget
	}{"allocation-decision", fportfolio.PortfolioTargetVersion, owner, f.DecisionTime, d, p})
}
func (o *JSONOutput) AllocationAccepted(p *fportfolio.PortfolioTarget, state backtest.State, at int64) error {
	return json.NewEncoder(o.Writer).Encode(struct {
		Kind      string
		Version   int
		Portfolio *fportfolio.PortfolioTarget
		AtMS      int64
		Book      backtest.State
	}{"allocation-accepted", fportfolio.PortfolioTargetVersion, p, at, state})
}

// Nav writes the decision-time mark-to-market equity ("nav" event: AtMS, NAV, Cash; consumers aggregate to days).
func (o *JSONOutput) Nav(s backtest.State, at int64) error {
	return json.NewEncoder(o.Writer).Encode(struct {
		Kind      string
		AtMS      int64
		NAV, Cash float64
	}{"nav", at, s.NAV, s.Cash})
}

func (o *JSONOutput) writePanel(f fcore.Frame, columns []string) error {
	if o.NoPanel {
		return nil
	}
	return research.WritePanel(o.Writer, f, columns, o.SIDs)
}
