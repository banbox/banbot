package research

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/pkg/stats"

	"github.com/banbox/banexg/utils"
)

var stages = []string{"conversion", "compile", "backtest", "optimize", "report"}
var phases = []string{"probe", "screen", "tune", "holdout", "stress", "prefix"}

type Protocol struct {
	Preset           string          `json:"preset"`
	Stages           []ProtocolStage `json:"stages"`
	RequiredPhases   []string        `json:"required_phases"`
	OptionalPhases   []string        `json:"optional_phases"`
	TrialMin         int             `json:"trial_min"`
	TrialMax         int             `json:"trial_max"`
	Objective        string          `json:"objective"`
	Timeframes       []string        `json:"timeframes"`
	MinScreens       int             `json:"min_screens"`
	TrainMonths      int             `json:"train_months"`
	HoldoutMonths    int             `json:"holdout_months"`
	RevalidationMin  int             `json:"revalidation_min"`
	ProbeSlippageBPS float64         `json:"probe_slippage_bps"`
	StressBPS        []float64       `json:"stress_bps"`
	Rating           RatingRules     `json:"rating"`
}

type ProtocolStage struct {
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

type RatingRules struct {
	ShortTrainingDays int     `json:"short_training_days"`
	ShortHoldoutDays  int     `json:"short_holdout_days"`
	MinTrades         int     `json:"min_trades"`
	HighUPI           float64 `json:"high_upi"`
	WinnerShare       float64 `json:"winner_share"`
	TradesPerGroup    int     `json:"trades_per_group"`
	MinPrefixMarks    int     `json:"min_prefix_marks"`
	NeighborSteps     int     `json:"neighbor_steps"`
	DeviationMaxGrade string  `json:"deviation_max_grade"`
}

func Preset(name string) (Protocol, error) {
	p := Protocol{
		Preset: name, RequiredPhases: slices.Clone(phases), OptionalPhases: []string{},
		TrialMin: 15, TrialMax: 40, Objective: "steady", MinScreens: 1,
		Timeframes:  []string{"1m", "5m", "15m", "1h", "4h", "8h", "1d"},
		TrainMonths: 12, HoldoutMonths: 6, RevalidationMin: 2,
		ProbeSlippageBPS: 2, StressBPS: []float64{10},
		Rating: RatingRules{180, 120, 100, 10, .4, 10, 10, 2, "C"},
	}
	for _, stage := range stages {
		p.Stages = append(p.Stages, ProtocolStage{stage, true})
	}
	switch name {
	case "", "default":
		p.Preset = "default"
	case "smoke":
		p.TrialMin, p.TrialMax, p.MinScreens = 6, 9, 2
	case "light":
		p.Stages[3].Enabled = false
		p.RequiredPhases, p.TrialMin, p.TrialMax = []string{"probe"}, 1, 1
		p.RevalidationMin, p.MinScreens = 0, 0
	default:
		return Protocol{}, fmt.Errorf("unknown protocol preset %q", name)
	}
	return p, nil
}

func LoadProtocol(spec string) (Protocol, error) {
	switch spec {
	case "", "default", "smoke", "light":
		return Preset(spec)
	}
	data, err := os.ReadFile(spec)
	if err != nil {
		return Protocol{}, err
	}
	var p Protocol
	if err := json.Unmarshal(data, &p); err != nil {
		return p, err
	}
	return p, p.validate()
}

func (p Protocol) validate() error {
	if p.TrialMin < 0 || p.TrialMax < max(1, p.TrialMin) || p.TrainMonths < 0 ||
		p.HoldoutMonths < 0 || p.RevalidationMin < 0 || p.MinScreens < 0 || p.MinScreens > len(p.Timeframes) {
		return fmt.Errorf("invalid protocol window, screen count or trial budget")
	}
	if !slices.Contains([]string{"steady", "upi", "sharpe", "return"}, p.Objective) {
		return fmt.Errorf("objective must be steady, upi, sharpe or return")
	}
	order := -1
	for _, stage := range p.Stages {
		index := slices.Index(stages, stage.Name)
		if index <= order {
			return fmt.Errorf("stages must be unique and in workflow order")
		}
		order = index
	}
	seen := make(map[string]bool)
	for _, phase := range append(slices.Clone(p.RequiredPhases), p.OptionalPhases...) {
		if !slices.Contains(phases, phase) || seen[phase] {
			return fmt.Errorf("unknown or repeated phase %q", phase)
		}
		seen[phase] = true
	}
	seenTF := make(map[string]bool)
	for _, tf := range p.Timeframes {
		if !timeframePattern.MatchString(tf) || seenTF[tf] {
			return fmt.Errorf("invalid or repeated timeframe %q", tf)
		}
		if seconds, err := utils.TFToSecSafe(tf); err != nil || seconds <= 0 {
			return fmt.Errorf("invalid timeframe %q", tf)
		}
		seenTF[tf] = true
	}
	for _, bps := range append(slices.Clone(p.StressBPS), p.ProbeSlippageBPS) {
		if !stats.IsFinite(bps) || bps < 0 {
			return fmt.Errorf("invalid slippage basis points")
		}
	}
	r := p.Rating
	if r.MinTrades < 0 || r.MinPrefixMarks < 2 || r.ShortTrainingDays < 0 || r.ShortHoldoutDays < 0 ||
		r.TradesPerGroup < 1 || r.NeighborSteps < 1 || !stats.IsFinite(r.HighUPI) || !stats.IsFinite(r.WinnerShare) ||
		r.WinnerShare < 0 || r.WinnerShare > 1 || !slices.Contains([]string{"C", "D"}, r.DeviationMaxGrade) {
		return fmt.Errorf("invalid rating rules")
	}
	return nil
}

func (p Protocol) stageEnabled(name string) bool {
	return slices.Contains(p.Stages, ProtocolStage{name, true})
}

func (p Protocol) permits(phase string) bool {
	return slices.Contains(p.RequiredPhases, phase) || slices.Contains(p.OptionalPhases, phase)
}

type ProtocolRevision struct {
	At       time.Time `json:"at"`
	Reason   string    `json:"reason"`
	Previous Protocol  `json:"previous"`
}

type ProtocolState struct {
	SchemaVersion int                `json:"schema_version"`
	Protocol      Protocol           `json:"protocol"`
	History       []ProtocolRevision `json:"history"`
	Deviations    []string           `json:"deviations"`
}

// Completed trials remain eligible evidence after a protocol revision. Each
// revision still applies the same frozen-input and ordering requirements.
func (s ProtocolState) validateRecordedTrial(e Experiment, trial Trial, prior []Trial) error {
	err := validateTrial(s.Protocol, e, trial, prior)
	if err == nil {
		return nil
	}
	for _, revision := range slices.Backward(s.History) {
		if validateTrial(revision.Previous, e, trial, prior) == nil {
			return nil
		}
	}
	return err
}

func protocolDeviations(p Protocol) []string {
	defaults, _ := Preset("default")
	result := []string{}
	for _, stage := range stages {
		if !p.stageEnabled(stage) {
			result = append(result, "stage_disabled:"+stage)
		}
	}
	for _, phase := range phases {
		if !slices.Contains(p.RequiredPhases, phase) {
			result = append(result, "phase_not_required:"+phase)
		}
	}
	if p.TrialMin < defaults.TrialMin || p.TrialMax > defaults.TrialMax {
		result = append(result, "trial_budget_changed")
	}
	if p.Objective != defaults.Objective {
		result = append(result, "objective_changed")
	}
	if !slices.Equal(p.Timeframes, defaults.Timeframes) {
		result = append(result, "timeframes_changed")
	}
	if p.MinScreens < defaults.MinScreens {
		result = append(result, "screen_minimum_reduced")
	}
	if p.TrainMonths < defaults.TrainMonths || p.HoldoutMonths < defaults.HoldoutMonths {
		result = append(result, "window_minimum_reduced")
	}
	if p.RevalidationMin < defaults.RevalidationMin {
		result = append(result, "revalidation_reduced")
	}
	if !slices.Equal(p.StressBPS, defaults.StressBPS) {
		result = append(result, "stress_changed")
	}
	if p.ProbeSlippageBPS != defaults.ProbeSlippageBPS {
		result = append(result, "probe_slippage_changed")
	}
	if p.Rating != defaults.Rating {
		result = append(result, "rating_rules_changed")
	}
	return result
}

func validProtocolDeviations(saved, current []string) bool {
	if slices.Equal(saved, current) {
		return true
	}
	i := slices.Index(current, "screen_minimum_reduced")
	if i < 0 {
		return false
	}
	// Earlier schema 3 runs used one label for both changes.
	merged := slices.Clone(current)
	if i > 0 && merged[i-1] == "timeframes_changed" {
		merged = slices.Delete(merged, i, i+1)
	} else {
		merged[i] = "timeframes_changed"
	}
	return slices.Equal(saved, merged)
}

func (r *Run) Protocol() (ProtocolState, error) {
	var state ProtocolState
	err := r.readJSON("protocol.json", &state)
	if err == nil {
		deviations := protocolDeviations(state.Protocol)
		if state.SchemaVersion != 1 || !validProtocolDeviations(state.Deviations, deviations) {
			return state, fmt.Errorf("invalid protocol state or deviations")
		}
		state.Deviations = deviations
		err = state.Protocol.validate()
		if err == nil {
			for _, revision := range state.History {
				if revision.At.IsZero() || strings.TrimSpace(revision.Reason) == "" || revision.Previous.validate() != nil {
					return state, fmt.Errorf("invalid protocol revision history")
				}
			}
		}
	}
	return state, err
}

func (r *Run) SetProtocol(ctx context.Context, p Protocol, reason string) (ProtocolState, error) {
	var state ProtocolState
	if strings.TrimSpace(reason) == "" {
		return state, fmt.Errorf("protocol changes require a reason")
	}
	if err := p.validate(); err != nil {
		return state, err
	}
	err := r.mutate(ctx, func() error {
		var err error
		state, err = r.Protocol()
		if err != nil {
			return err
		}
		state.History = append(state.History, ProtocolRevision{time.Now().UTC(), reason, state.Protocol})
		state.Protocol = p
		state.Deviations = protocolDeviations(p)
		return r.saveJSON("protocol.json", state)
	})
	return state, err
}
