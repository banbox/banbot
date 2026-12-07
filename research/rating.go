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
	frozen := TrialMetrics{}
	var stress []TrialMetrics
	noPositiveDefaults, activeDefaults := true, 0
	groupCount := 0
	objectives := make(map[string]*float64)
	for _, t := range m.Trials {
		value := t.UPI
		switch p.Objective {
		case "sharpe":
			value = &t.Sharpe
		case "return":
			value = &t.Return
		}
		objectives[t.ID] = value
		if t.ID == e.FrozenTrial {
			frozen = t
		}
		switch t.Phase {
		case "screen":
			if t.Orders > 0 {
				activeDefaults++
				noPositiveDefaults = noPositiveDefaults && !positive(value)
			}
		case "stress":
			stress = append(stress, t)
		case "tune":
			groupCount++
		}
	}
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
	var validation []float64
	adequateWindows := 0
	for _, t := range m.Revalidation {
		v := t.UPI
		switch p.Objective {
		case "sharpe":
			v = &t.Sharpe
		case "return":
			v = &t.Return
		}
		if v != nil && t.Orders >= settings.MinTrades && hasMonths(t.Start, t.End, p.HoldoutMonths) {
			adequateWindows++
			validation = append(validation, *v)
		}
	}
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
	switch {
	case len(r.Risks) > 0:
		r.Grade = "D"
	case len(m.Deviations) > 0:
		r.Grade = settings.DeviationMaxGrade
	case len(r.Reasons) > 0:
		r.Grade = "C"
	case profitable && len(validation) > 0 && !nonpositive && allStressPositive && neighbors != "unstable":
		r.Grade = "A"
	}
	return r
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
