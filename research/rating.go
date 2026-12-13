package research

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

func positive(v *float64) bool { return v != nil && *v > 0 }

func grade(p Protocol, e Experiment, m Assessment, a Audit, main auditedTrial, records map[string]TrialRecord) Rating {
	r := Rating{2, m.RunID, m.Primary, "B", "常规", []string{}, []string{}, []string{}}
	flag := func(name string, present, risk bool) {
		if present {
			r.Flags = append(r.Flags, name)
			if risk {
				r.Risks = append(r.Risks, name)
			}
		}
	}
	low := func(msg string, present bool) {
		if present {
			r.Reasons = append(r.Reasons, msg)
		}
	}
	settings := p.Rating
	d := main.detail
	obj := metric(d, p.Objective)
	profitable := positive(obj) && d.Return > 0
	scan := scanTrials(p, e, m)
	frozen, stress, objectives := scan.frozen, scan.stress, scan.objectives
	noPositiveDefaults, activeDefaults, groupCount := scan.noPositiveDefaults, scan.activeDefaults, scan.groupCount
	train, trainErr := window(e.TrainStart, e.TrainEnd)
	hasHoldout := records[m.Primary].Phase == "holdout"
	flag("short_holdout", hasHoldout && d.End-d.Start < int64(settings.ShortHoldoutDays)*dayMS, false)
	flag("short_training", trainErr == nil && train.end-train.start < int64(settings.ShortTrainingDays)*dayMS, false)
	flag("high_upi", d.UPI != nil && *d.UPI > settings.HighUPI, false)
	concentrated := false
	for _, id := range []string{m.Primary, e.FrozenTrial} {
		if v := a.Trials[id].WinnerShare; v != nil && *v > settings.WinnerShare {
			concentrated = true
		}
	}
	flag("single_trade_concentration", concentrated, profitable)
	flag("low_trade_count", d.Orders < settings.MinTrades, false)
	flag("no_trade", m.Outcome == "no_trade_holdout", false)
	frozenPositive := positive(objectives[e.FrozenTrial])
	tuningDependent := activeDefaults > 0 && noPositiveDefaults && frozenPositive
	flag("tuning_dependent", tuningDependent, profitable && frozenPositive)
	neighbors := neighborhoodStatus(e, records, objectives, settings.NeighborSteps)
	flag("unstable_neighborhood", neighbors == "unstable", profitable && frozenPositive)
	costFlip, allStressPositive, adequateStress := false, len(stress) > 0, true
	for _, t := range stress {
		v := objectives[t.ID]
		costFlip = costFlip || (v != nil && ((*v < 0 && positive(obj)) || (t.Return < 0 && d.Return > 0)))
		allStressPositive = allStressPositive && positive(v) && t.Return > 0
		adequateStress = adequateStress && v != nil
	}
	flag("negative_after_cost_stress", costFlip, profitable)
	validation, adequateWindows := walkForwardSamples(p, m.Revalidation)
	slices.Sort(validation)
	nonpositive := len(validation) > 0 && validation[0] <= 0
	medianNonpositive := len(validation) > 0 && (validation[(len(validation)-1)/2]+validation[len(validation)/2])/2 <= 0
	insufficient := adequateWindows < p.RevalidationMin
	flag("walk_forward_nonpositive", nonpositive, profitable && !insufficient && medianNonpositive)
	flag("insufficient_walk_forward", insufficient, false)
	prefixMatch := len(a.Prefixes) > 0
	for _, row := range a.Prefixes {
		prefixMatch = prefixMatch && row.Status == "match"
	}
	mismatch := slices.ContainsFunc(a.Prefixes, func(a PrefixAudit) bool { return a.Status == "mismatch" })
	flag("lookahead_mismatch", mismatch, true)
	if exec := a.Execution; exec != nil {
		flag("fill_outside_physical_range", exec.OutsideRange > 0, true)
		flag("fill_time_mismatch", exec.OutsideWindow+exec.BeforeSignal > 0, true)
		sparse := exec.MissingBar+exec.WithoutSignal+exec.Coarse > 0
		flag("insufficient_fill_evidence", sparse, false)
		low("insufficient_fill_evidence", sparse)
	}
	for _, bps := range p.StressBPS {
		found := slices.ContainsFunc(a.Slippage, func(s SlippageAudit) bool {
			return s.BPS[1] == bps || (s.BPS[0] >= bps && s.BPS[1] > s.BPS[0])
		})
		if profitable && !found {
			flag("insufficient_cost_stress", true, false)
			low("insufficient_cost_stress", true)
			break
		}
	}
	low("protocol_deviations", len(m.Deviations) > 0)
	low("training_window_below_minimum", trainErr == nil && !hasMonths(train.start, train.end, p.TrainMonths))
	low("holdout_window_below_minimum", hasHoldout && !hasMonths(d.Start, d.End, p.HoldoutMonths))
	low("primary_or_frozen_trades_below_minimum", d.Orders < settings.MinTrades || (frozen.ID != "" && frozen.Orders < settings.MinTrades))
	low("revalidation_samples_below_minimum", insufficient || adequateWindows < len(m.Revalidation))
	low("too_many_parameter_groups", groupCount > max(1, frozen.Orders/settings.TradesPerGroup))
	low("objective_undefined", obj == nil)
	low("zero_trade_holdout", m.Outcome == "no_trade_holdout")
	low("prefix_unverified", !prefixMatch && !mismatch)
	low("cost_stress_unverified", len(stress) == 0 || !adequateStress)
	low("neighborhood_unverified", neighbors == "unverified")
	if len(r.Reasons) > 0 {
		r.Confidence = "低"
	}
	r.Grade = gradeLetter(r, settings.DeviationMaxGrade, len(m.Deviations) > 0, profitable && len(validation) > 0 && !nonpositive && allStressPositive && neighbors != "unstable")
	return r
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
	}
	return t.UPI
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
