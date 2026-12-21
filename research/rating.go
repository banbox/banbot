package research

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

func positive(v *float64) bool { return v != nil && *v > 0 }

// gradeState carries the inputs and intermediate verdicts shared by the grade phases.
type gradeState struct {
	r          Rating
	p          Protocol
	e          Experiment
	m          Assessment
	a          Audit
	d          EngineMetrics
	settings   RatingRules
	records    map[string]TrialRecord
	scan       trialScan
	obj        *float64
	profitable bool
	train      span
	trainErr   error
	hasHoldout bool
	// verdicts produced by the phases
	neighbors         string
	allStressPositive bool
	adequateStress    bool
	validation        []float64
	nonpositive       bool
	insufficient      bool
	adequateWindows   int
	prefixMatch       bool
	mismatch          bool
}

func (s *gradeState) flag(name string, present, risk bool) {
	if present {
		s.r.Flags = append(s.r.Flags, name)
		if risk {
			s.r.Risks = append(s.r.Risks, name)
		}
	}
}

func (s *gradeState) low(msg string, present bool) {
	if present {
		s.r.Reasons = append(s.r.Reasons, msg)
	}
}

func grade(p Protocol, e Experiment, m Assessment, a Audit, main auditedTrial, records map[string]TrialRecord) Rating {
	d := main.detail
	obj := metric(d, p.Objective)
	s := &gradeState{
		r:          Rating{2, m.RunID, m.Primary, "B", "常规", []string{}, []string{}, []string{}},
		p:          p,
		e:          e,
		m:          m,
		a:          a,
		d:          d,
		settings:   p.Rating,
		records:    records,
		scan:       scanTrials(p, e, m),
		obj:        obj,
		profitable: positive(obj) && d.Return > 0,
		hasHoldout: records[m.Primary].Phase == "holdout",
	}
	s.train, s.trainErr = window(e.TrainStart, e.TrainEnd)
	s.flagWindowsAndConcentration()
	s.flagTuningAndNeighborhood()
	s.flagCostStress()
	s.flagWalkForward()
	s.flagAuditEvidence()
	s.collectLowConfidenceReasons()
	r := s.r
	if len(r.Reasons) > 0 {
		r.Confidence = "低"
	}
	r.Grade = gradeLetter(r, s.settings.DeviationMaxGrade, len(m.Deviations) > 0, s.profitable && len(s.validation) > 0 && !s.nonpositive && s.allStressPositive && s.neighbors != "unstable")
	return r
}

// flagWindowsAndConcentration flags short windows, trade count and single-trade concentration.
func (s *gradeState) flagWindowsAndConcentration() {
	d, settings := s.d, s.settings
	s.flag("short_holdout", s.hasHoldout && d.End-d.Start < int64(settings.ShortHoldoutDays)*dayMS, false)
	s.flag("short_training", s.trainErr == nil && s.train.end-s.train.start < int64(settings.ShortTrainingDays)*dayMS, false)
	s.flag("high_upi", d.UPI != nil && *d.UPI > settings.HighUPI, false)
	concentrated := false
	for _, id := range []string{s.m.Primary, s.e.FrozenTrial} {
		if v := s.a.Trials[id].WinnerShare; v != nil && *v > settings.WinnerShare {
			concentrated = true
		}
	}
	s.flag("single_trade_concentration", concentrated, s.profitable)
	s.flag("low_trade_count", d.Orders < settings.MinTrades, false)
	s.flag("no_trade", s.m.Outcome == "no_trade_holdout", false)
}

// flagTuningAndNeighborhood flags results that depend on tuning or sit on an unstable parameter neighborhood.
func (s *gradeState) flagTuningAndNeighborhood() {
	frozenPositive := positive(s.scan.objectives[s.e.FrozenTrial])
	tuningDependent := s.scan.activeDefaults > 0 && s.scan.noPositiveDefaults && frozenPositive
	s.flag("tuning_dependent", tuningDependent, s.profitable && frozenPositive)
	s.neighbors = neighborhoodStatus(s.e, s.records, s.scan.objectives, s.settings.NeighborSteps)
	s.flag("unstable_neighborhood", s.neighbors == "unstable", s.profitable && frozenPositive)
}

// flagCostStress evaluates the stress trials against the primary result.
func (s *gradeState) flagCostStress() {
	costFlip, allStressPositive, adequateStress := false, len(s.scan.stress) > 0, true
	for _, t := range s.scan.stress {
		v := s.scan.objectives[t.ID]
		costFlip = costFlip || (v != nil && ((*v < 0 && positive(s.obj)) || (t.Return < 0 && s.d.Return > 0)))
		allStressPositive = allStressPositive && positive(v) && t.Return > 0
		adequateStress = adequateStress && v != nil
	}
	s.allStressPositive, s.adequateStress = allStressPositive, adequateStress
	s.flag("negative_after_cost_stress", costFlip, s.profitable)
}

// flagWalkForward evaluates the revalidation windows.
func (s *gradeState) flagWalkForward() {
	validation, adequateWindows := walkForwardSamples(s.p, s.m.Revalidation)
	slices.Sort(validation)
	nonpositive := len(validation) > 0 && validation[0] <= 0
	medianNonpositive := len(validation) > 0 && (validation[(len(validation)-1)/2]+validation[len(validation)/2])/2 <= 0
	insufficient := adequateWindows < s.p.RevalidationMin
	s.validation, s.nonpositive, s.insufficient, s.adequateWindows = validation, nonpositive, insufficient, adequateWindows
	s.flag("walk_forward_nonpositive", nonpositive, s.profitable && !insufficient && medianNonpositive)
	s.flag("insufficient_walk_forward", insufficient, false)
}

// flagAuditEvidence flags lookahead, fill and slippage audit findings.
func (s *gradeState) flagAuditEvidence() {
	a := s.a
	prefixMatch := len(a.Prefixes) > 0
	for _, row := range a.Prefixes {
		prefixMatch = prefixMatch && row.Status == "match"
	}
	mismatch := slices.ContainsFunc(a.Prefixes, func(a PrefixAudit) bool { return a.Status == "mismatch" })
	s.prefixMatch, s.mismatch = prefixMatch, mismatch
	s.flag("lookahead_mismatch", mismatch, true)
	if exec := a.Execution; exec != nil {
		s.flag("fill_outside_physical_range", exec.OutsideRange > 0, true)
		s.flag("fill_time_mismatch", exec.OutsideWindow+exec.BeforeSignal > 0, true)
		sparse := exec.MissingBar+exec.WithoutSignal+exec.Coarse > 0
		s.flag("insufficient_fill_evidence", sparse, false)
		s.low("insufficient_fill_evidence", sparse)
	}
	for _, bps := range s.p.StressBPS {
		found := slices.ContainsFunc(a.Slippage, func(sl SlippageAudit) bool {
			return sl.BPS[1] == bps || (sl.BPS[0] >= bps && sl.BPS[1] > sl.BPS[0])
		})
		if s.profitable && !found {
			s.flag("insufficient_cost_stress", true, false)
			s.low("insufficient_cost_stress", true)
			break
		}
	}
}

// collectLowConfidenceReasons records why the rating confidence is low.
func (s *gradeState) collectLowConfidenceReasons() {
	p, m, d, settings, frozen := s.p, s.m, s.d, s.settings, s.scan.frozen
	s.low("protocol_deviations", len(m.Deviations) > 0)
	s.low("training_window_below_minimum", s.trainErr == nil && !hasMonths(s.train.start, s.train.end, p.TrainMonths))
	s.low("holdout_window_below_minimum", s.hasHoldout && !hasMonths(d.Start, d.End, p.HoldoutMonths))
	s.low("primary_or_frozen_trades_below_minimum", d.Orders < settings.MinTrades || (frozen.ID != "" && frozen.Orders < settings.MinTrades))
	s.low("revalidation_samples_below_minimum", s.insufficient || s.adequateWindows < len(m.Revalidation))
	s.low("too_many_parameter_groups", s.scan.groupCount > max(1, frozen.Orders/settings.TradesPerGroup))
	s.low("objective_undefined", s.obj == nil)
	s.low("zero_trade_holdout", m.Outcome == "no_trade_holdout")
	s.low("prefix_unverified", !s.prefixMatch && !s.mismatch)
	s.low("cost_stress_unverified", len(s.scan.stress) == 0 || !s.adequateStress)
	s.low("neighborhood_unverified", s.neighbors == "unverified")
}

// gradeLetter maps the collected risks/reasons to the final letter; the default is B.
func gradeLetter(r Rating, deviationMax string, deviated, clean bool) string {
	switch {
	case len(r.Risks) > 0:
		return "D"
	case deviated:
		return deviationMax
	case len(r.Reasons) > 0:
		return "C"
	case clean:
		return "A"
	}
	return r.Grade
}

// objectiveValue selects the protocol objective from a trial's metrics.
func objectiveValue(objective string, t TrialMetrics) *float64 {
	switch objective {
	case "sharpe":
		return &t.Sharpe
	case "return":
		return &t.Return
	case "upi":
		return t.UPI
	}
	return t.Steady
}

// trialScan is the per-trial aggregate used by grade.
type trialScan struct {
	frozen             TrialMetrics
	stress             []TrialMetrics
	noPositiveDefaults bool
	activeDefaults     int
	groupCount         int
	objectives         map[string]*float64
}

func scanTrials(p Protocol, e Experiment, m Assessment) trialScan {
	sc := trialScan{noPositiveDefaults: true, objectives: make(map[string]*float64)}
	for _, t := range m.Trials {
		value := objectiveValue(p.Objective, t)
		sc.objectives[t.ID] = value
		if t.ID == e.FrozenTrial {
			sc.frozen = t
		}
		switch t.Phase {
		case "screen":
			if t.Orders > 0 {
				sc.activeDefaults++
				sc.noPositiveDefaults = sc.noPositiveDefaults && !positive(value)
			}
		case "stress":
			sc.stress = append(sc.stress, t)
		case "tune":
			sc.groupCount++
		}
	}
	return sc
}

// walkForwardSamples returns the objective of each adequate revalidation window and their count.
func walkForwardSamples(p Protocol, rows []TrialMetrics) (validation []float64, adequate int) {
	for _, t := range rows {
		v := objectiveValue(p.Objective, t)
		if v != nil && t.Orders >= p.Rating.MinTrades && hasMonths(t.Start, t.End, p.HoldoutMonths) {
			adequate++
			validation = append(validation, *v)
		}
	}
	return validation, adequate
}

func neighborhoodStatus(e Experiment, rows map[string]TrialRecord, objectives map[string]*float64, steps int) string {
	frozen := rows[e.FrozenTrial]
	if frozen.Phase != "tune" {
		return "not_applicable"
	}
	axes := func(row TrialRecord) map[string]any {
		result := make(map[string]any)
		pol, _ := policies(row.Config)
		for i, item := range pol {
			params, _ := item["params"].(map[string]any)
			for key, val := range params {
				result[fmt.Sprintf("%d:%s", i, key)] = val
			}
		}
		return result
	}
	center := axes(frozen)
	matches := make(map[string]map[float64]*float64)
	for name, value := range center {
		if _, numeric := value.(float64); numeric {
			matches[name] = make(map[float64]*float64)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(rows)) {
		row := rows[id]
		vals := axes(row)
		if row.Phase != "tune" || len(vals) != len(center) {
			continue
		}
		change, changes := "", 0
		for name, val := range center {
			if !equalParam(val, vals[name]) {
				change = name
				changes++
			}
		}
		if v, ok := vals[change].(float64); ok && changes == 1 && matches[change] != nil {
			matches[change][v] = objectives[id]
		}
	}
	unverified := len(matches) != len(center) || len(matches) == 0
	for axis, vals := range matches {
		c := center[axis].(float64)
		grid := slices.Clone(e.ParameterGrid[axis])
		declared := slices.Contains(grid, c)
		if !declared {
			grid = slices.Sorted(maps.Keys(vals))
		}
		slices.Sort(grid)
		grid = slices.Compact(grid)
		lower := slices.DeleteFunc(slices.Clone(grid), func(v float64) bool { return v >= c })
		upper := slices.DeleteFunc(slices.Clone(grid), func(v float64) bool { return v <= c })
		unverified = unverified || !declared || len(lower) == 0 || len(upper) == 0
		for _, v := range append(lower[max(0, len(lower)-steps):], upper[:min(len(upper), steps)]...) {
			metric, found := vals[v]
			if found && !positive(metric) {
				return "unstable"
			}
			unverified = unverified || !found
		}
	}
	if unverified {
		return "unverified"
	}
	return "stable"
}

func equalParam(a, b any) bool {
	return strings.Compare(fmt.Sprintf("%T:%v", a, a), fmt.Sprintf("%T:%v", b, b)) == 0
}
