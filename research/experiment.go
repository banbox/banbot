package research

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
)

type Trial struct {
	ID     string         `json:"id"`
	Phase  string         `json:"phase"`
	Config map[string]any `json:"config"`
}

type Experiment struct {
	TrainStart        string               `json:"train_start"`
	TrainEnd          string               `json:"train_end"`
	HoldoutStart      string               `json:"holdout_start"`
	HoldoutEnd        string               `json:"holdout_end"`
	SkippedTimeframes map[string]string    `json:"skipped_timeframes"`
	VisibilitySources []string             `json:"visibility_sources"`
	SelectedTimeframe string               `json:"selected_timeframe,omitempty"`
	SelectionReason   string               `json:"selection_reason,omitempty"`
	FrozenTrial       string               `json:"frozen_trial,omitempty"`
	ParameterGrid     map[string][]float64 `json:"parameter_grid,omitempty"`
}

type span struct{ start, end int64 }

func timestamp(v any) (int64, error) {
	raw, _ := v.(string)
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05", time.DateOnly, "20060102"} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, fmt.Errorf("invalid absolute date %q", raw)
}

func window(start, end any) (span, error) {
	a, err := timestamp(start)
	if err != nil {
		return span{}, err
	}
	b, err := timestamp(end)
	if err != nil {
		return span{}, err
	}
	if a >= b {
		return span{}, fmt.Errorf("window must start before its end")
	}
	return span{a, b}, nil
}

func (t Trial) window() (span, error) { return window(t.Config["time_start"], t.Config["time_end"]) }

func cloneConfig(cfg map[string]any, values ...string) map[string]any {
	copy := maps.Clone(cfg)
	for _, name := range values {
		delete(copy, name)
	}
	return copy
}

func policies(cfg map[string]any) ([]map[string]any, error) {
	raw, ok := cfg["run_policy"].([]any)
	if !ok || len(raw) == 0 {
		return nil, fmt.Errorf("trial requires run_policy")
	}
	result := make([]map[string]any, 0, len(raw))
	for _, value := range raw {
		policy, ok := value.(map[string]any)
		name, _ := policy["name"].(string)
		if !ok || strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("trial policies require a strategy name")
		}
		result = append(result, policy)
	}
	return result, nil
}

func (t Trial) timeframe() (string, error) {
	pol, err := policies(t.Config)
	if err != nil {
		return "", err
	}
	var tf string
	for _, policy := range pol {
		values, ok := policy["run_timeframes"].([]any)
		if !ok || len(values) != 1 {
			return "", fmt.Errorf("trial policies must use a single explicit timeframe")
		}
		value, _ := values[0].(string)
		if !timeframePattern.MatchString(value) || (tf != "" && tf != value) {
			return "", fmt.Errorf("trial policies must share one valid timeframe")
		}
		tf = value
	}
	return tf, nil
}

func editPolicies(cfg map[string]any, edit func(int, map[string]any)) map[string]any {
	copy := maps.Clone(cfg)
	pol, _ := policies(cfg)
	rows := make([]any, len(pol))
	for i, p := range pol {
		row := maps.Clone(p)
		edit(i, row)
		rows[i] = row
	}
	copy["run_policy"] = rows
	return copy
}

func withoutPolicy(cfg map[string]any, fields ...string) map[string]any {
	return editPolicies(cfg, func(_ int, row map[string]any) {
		for _, field := range fields {
			delete(row, field)
		}
	})
}

type TrialProtocol struct {
	TrainStart        string               `json:"train_start,omitempty"`
	TrainEnd          string               `json:"train_end,omitempty"`
	HoldoutStart      string               `json:"holdout_start,omitempty"`
	HoldoutEnd        string               `json:"holdout_end,omitempty"`
	SkippedTimeframes map[string]string    `json:"skipped_timeframes,omitempty"`
	VisibilitySources []string             `json:"visibility_sources,omitempty"`
	SelectedTimeframe string               `json:"selected_timeframe,omitempty"`
	SelectionReason   string               `json:"selection_reason,omitempty"`
	FrozenTrial       string               `json:"frozen_trial,omitempty"`
	ParameterGrid     map[string][]float64 `json:"parameter_grid,omitempty"`
}

func (e Experiment) snapshot(phase string) TrialProtocol {
	if phase == "probe" {
		return TrialProtocol{}
	}
	p := TrialProtocol{
		TrainStart: e.TrainStart, TrainEnd: e.TrainEnd, HoldoutStart: e.HoldoutStart, HoldoutEnd: e.HoldoutEnd,
		SkippedTimeframes: e.SkippedTimeframes, VisibilitySources: e.VisibilitySources,
	}
	if len(p.SkippedTimeframes) == 0 {
		p.SkippedTimeframes = nil
	}
	if len(p.VisibilitySources) == 0 {
		p.VisibilitySources = nil
	}
	if phase != "screen" {
		p.SelectedTimeframe, p.SelectionReason = e.SelectedTimeframe, e.SelectionReason
		if len(e.ParameterGrid) > 0 {
			p.ParameterGrid = e.ParameterGrid
		}
	}
	if slices.Contains([]string{"holdout", "stress", "prefix"}, phase) {
		p.FrozenTrial = e.FrozenTrial
	}
	return p
}

func (e Experiment) eligible(p Protocol) ([]string, error) {
	for tf, reason := range e.SkippedTimeframes {
		if !slices.Contains(p.Timeframes, tf) || strings.TrimSpace(reason) == "" {
			return nil, fmt.Errorf("skipped timeframe %q requires a reason and must be a candidate", tf)
		}
	}
	known := make(map[string]bool)
	for _, source := range e.VisibilitySources {
		if strings.TrimSpace(source) == "" || known[source] {
			return nil, fmt.Errorf("visibility_sources must contain distinct names")
		}
		known[source] = true
	}
	eligible := slices.DeleteFunc(slices.Clone(p.Timeframes), func(tf string) bool {
		return e.SkippedTimeframes[tf] != ""
	})
	if len(eligible) < p.MinScreens && slices.Contains(p.RequiredPhases, "screen") {
		return nil, fmt.Errorf("not enough eligible timeframes")
	}
	return eligible, nil
}

// priorTrials is the pure summary of the trials already recorded when a new one is submitted.
type priorTrials struct {
	screens                   []Trial
	selected, frozen, holdout Trial
	tuned                     bool
}

// summarizePrior classifies earlier trials; a repeated ID is an error.
func summarizePrior(e Experiment, t Trial, prior []Trial) (priorTrials, error) {
	var s priorTrials
	for _, row := range prior {
		if row.ID == t.ID {
			return s, fmt.Errorf("duplicate trial ID")
		}
		if row.ID == e.FrozenTrial {
			s.frozen = row
		}
		switch row.Phase {
		case "screen":
			s.screens = append(s.screens, row)
			rowTF, _ := row.timeframe()
			if rowTF == e.SelectedTimeframe {
				s.selected = row
			}
		case "holdout":
			s.holdout = row
		case "tune":
			s.tuned = true
		}
	}
	return s, nil
}

func validateTrial(p Protocol, e Experiment, t Trial, prior []Trial) error {
	if !identifier.MatchString(t.ID) || !p.permits(t.Phase) {
		return fmt.Errorf("invalid trial ID or disabled phase: %s", t.ID)
	}
	// These overrides preserve the run's fixed data source and strict execution settings.
	for _, key := range []string{"database", "exchange", "env", "market_type", "contract_type",
		"include", "bt_no_kline_download", "bt_strict", "display_timezone", "bt_record_signals", "data_dir"} {
		if _, ok := t.Config[key]; ok {
			return fmt.Errorf("trial cannot override %s", key)
		}
	}
	w, err := t.window()
	if err != nil {
		return err
	}
	tf, err := t.timeframe()
	if err != nil {
		return err
	}
	if !slices.Contains(p.Timeframes, tf) {
		return fmt.Errorf("timeframe %q is outside protocol candidates", tf)
	}
	state, err := summarizePrior(e, t, prior)
	if err != nil {
		return err
	}
	if t.Phase == "probe" {
		if len(prior) != 0 {
			return fmt.Errorf("probe must precede the matrix")
		}
		return nil
	}
	train, err := window(e.TrainStart, e.TrainEnd)
	if err != nil {
		return err
	}
	if e.HoldoutStart != "" || e.HoldoutEnd != "" {
		holdout, err := window(e.HoldoutStart, e.HoldoutEnd)
		if err != nil || train.end > holdout.start {
			return fmt.Errorf("training and holdout must be ordered and disjoint")
		}
	}
	for _, row := range prior {
		if row.Phase == "probe" {
			probe, _ := row.window()
			if probe.start < train.start || probe.end > train.end {
				return fmt.Errorf("probe must be within training")
			}
		}
	}
	eligible, err := e.eligible(p)
	if err != nil {
		return err
	}
	if t.Phase == "screen" {
		return validateScreen(t, state, eligible, tf, w, train)
	}
	if slices.Contains(p.RequiredPhases, "screen") && (len(state.screens) != len(eligible) || state.selected.ID == "") {
		return fmt.Errorf("complete eligible screens before selecting the training timeframe")
	}
	if tf != e.SelectedTimeframe || strings.TrimSpace(e.SelectionReason) == "" {
		return fmt.Errorf("selected timeframe and rationale required")
	}
	if t.Phase == "tune" {
		return validateTune(t, state, prior, w, train)
	}
	return validateConfirmation(p, e, t, state, w, train)
}

// validateScreen: default parameters on the fixed training window, differing only in timeframe.
func validateScreen(t Trial, s priorTrials, eligible []string, tf string, w, train span) error {
	if s.tuned || s.holdout.ID != "" || !slices.Contains(eligible, tf) || w != train ||
		!reflect.DeepEqual(withoutPolicy(t.Config, "params", "pair_params"), t.Config) {
		return fmt.Errorf("screen needs default parameters on the fixed training window before tuning")
	}
	for _, row := range s.screens {
		rowTF, _ := row.timeframe()
		if rowTF == tf || !reflect.DeepEqual(withoutPolicy(row.Config, "run_timeframes"), withoutPolicy(t.Config, "run_timeframes")) {
			return fmt.Errorf("screens must differ only in timeframe")
		}
	}
	return nil
}

// validateTune: strategy parameters vary inside training, before holdout, without repeats.
func validateTune(t Trial, s priorTrials, prior []Trial, w, train span) error {
	if s.holdout.ID != "" || w != train {
		return fmt.Errorf("tuning must stay in training and precede holdout")
	}
	if s.selected.ID != "" && (!reflect.DeepEqual(withoutPolicy(t.Config, "params"), s.selected.Config) ||
		reflect.DeepEqual(t.Config, s.selected.Config)) {
		return fmt.Errorf("tune must vary strategy parameters only")
	}
	for _, row := range prior {
		if row.Phase == "tune" && reflect.DeepEqual(row.Config, t.Config) {
			return fmt.Errorf("duplicate tuning configuration")
		}
	}
	return nil
}

// validateConfirmation covers the post-freeze phases: holdout, stress and prefix.
func validateConfirmation(p Protocol, e Experiment, t Trial, s priorTrials, w, train span) error {
	hold, err := window(e.HoldoutStart, e.HoldoutEnd)
	if err != nil || train.end > hold.start {
		return fmt.Errorf("training and holdout must be ordered and disjoint")
	}
	if s.frozen.Phase != "screen" && s.frozen.Phase != "tune" {
		return fmt.Errorf("holdout requires a frozen training trial")
	}
	if slices.Contains(p.RequiredPhases, "tune") && !s.tuned {
		return fmt.Errorf("compare a different parameter group before freezing")
	}
	switch t.Phase {
	case "holdout":
		if s.holdout.ID != "" || w != hold ||
			!reflect.DeepEqual(cloneConfig(t.Config, "time_start", "time_end"), cloneConfig(s.frozen.Config, "time_start", "time_end")) {
			return fmt.Errorf("holdout must preserve frozen inputs on the separate holdout window")
		}
	case "stress":
		bps, ok := t.Config["bt_slippage_bps"].(float64)
		base, _ := s.holdout.Config["bt_slippage_bps"].(float64)
		if s.holdout.ID == "" || !ok || bps <= base ||
			!reflect.DeepEqual(cloneConfig(t.Config, "bt_slippage_bps"), cloneConfig(s.holdout.Config, "bt_slippage_bps")) {
			return fmt.Errorf("stress must only increase holdout slippage")
		}
	case "prefix":
		if s.holdout.ID == "" || w.end >= hold.end ||
			!reflect.DeepEqual(cloneConfig(t.Config, "time_end"), cloneConfig(s.holdout.Config, "time_end")) {
			return fmt.Errorf("prefix may only shorten the holdout")
		}
	}
	return nil
}

func normalizedTrials(rows []Trial) ([]Trial, error) {
	raw, err := json.Marshal(rows)
	if err != nil {
		return nil, err
	}
	var copy []Trial
	err = json.Unmarshal(raw, &copy)
	return copy, err
}
