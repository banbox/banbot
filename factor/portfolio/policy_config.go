package fportfolio

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/banbox/banbot/pkg/stats"
)

type RebalanceConfig struct {
	EveryBars       int     `json:"every_bars,omitempty" yaml:"every_bars,omitempty"`
	Anchor          int64   `json:"anchor,omitempty" yaml:"anchor,omitempty"`
	Phase           int     `json:"phase,omitempty" yaml:"phase,omitempty"`
	Duration        string  `json:"duration,omitempty" yaml:"duration,omitempty"`
	Calendar        string  `json:"calendar,omitempty" yaml:"calendar,omitempty"`
	CalendarVersion string  `json:"calendar_version,omitempty" yaml:"calendar_version,omitempty"`
	Timezone        string  `json:"timezone,omitempty" yaml:"timezone,omitempty"`
	DriftThreshold  float64 `json:"drift_threshold,omitempty" yaml:"drift_threshold,omitempty"`
}
type SelectionConfig struct {
	LongK              int            `json:"long_k,omitempty" yaml:"long_k,omitempty"`
	ShortK             int            `json:"short_k,omitempty" yaml:"short_k,omitempty"`
	LongQuantile       float64        `json:"long_quantile,omitempty" yaml:"long_quantile,omitempty"`
	ShortQuantile      float64        `json:"short_quantile,omitempty" yaml:"short_quantile,omitempty"`
	LongMinScore       *float64       `json:"long_min_score,omitempty" yaml:"long_min_score,omitempty"`
	ShortMaxScore      *float64       `json:"short_max_score,omitempty" yaml:"short_max_score,omitempty"`
	UnfilledSlotPolicy string         `json:"unfilled_slot_policy,omitempty" yaml:"unfilled_slot_policy,omitempty"`
	RetainRank         int            `json:"retain_rank,omitempty" yaml:"retain_rank,omitempty"`
	Dropout            int            `json:"dropout,omitempty" yaml:"dropout,omitempty"`
	GroupQuota         map[string]int `json:"group_quota,omitempty" yaml:"group_quota,omitempty"`
	MissingScores      string         `json:"missing_scores,omitempty" yaml:"missing_scores,omitempty"`
}
type HoldingRule struct {
	MinBars         int     `json:"min_bars,omitempty" yaml:"min_bars,omitempty"`
	MaxBars         int     `json:"max_bars,omitempty" yaml:"max_bars,omitempty"`
	MinDuration     string  `json:"min_duration,omitempty" yaml:"min_duration,omitempty"`
	MaxDuration     string  `json:"max_duration,omitempty" yaml:"max_duration,omitempty"`
	StopLossPct     float64 `json:"stop_loss_pct,omitempty" yaml:"stop_loss_pct,omitempty"`
	TrailingStopPct float64 `json:"trailing_stop_pct,omitempty" yaml:"trailing_stop_pct,omitempty"`
}

// Pointer overrides distinguish an omitted value from an explicit zero.
type HoldingOverride struct {
	MinBars         *int     `json:"min_bars,omitempty" yaml:"min_bars,omitempty"`
	MaxBars         *int     `json:"max_bars,omitempty" yaml:"max_bars,omitempty"`
	MinDuration     *string  `json:"min_duration,omitempty" yaml:"min_duration,omitempty"`
	MaxDuration     *string  `json:"max_duration,omitempty" yaml:"max_duration,omitempty"`
	StopLossPct     *float64 `json:"stop_loss_pct,omitempty" yaml:"stop_loss_pct,omitempty"`
	TrailingStopPct *float64 `json:"trailing_stop_pct,omitempty" yaml:"trailing_stop_pct,omitempty"`
}
type HoldingConfig struct {
	MinBars         int                        `json:"min_bars,omitempty" yaml:"min_bars,omitempty"`
	MaxBars         int                        `json:"max_bars,omitempty" yaml:"max_bars,omitempty"`
	MinDuration     string                     `json:"min_duration,omitempty" yaml:"min_duration,omitempty"`
	MaxDuration     string                     `json:"max_duration,omitempty" yaml:"max_duration,omitempty"`
	StopLossPct     float64                    `json:"stop_loss_pct,omitempty" yaml:"stop_loss_pct,omitempty"`
	TrailingStopPct float64                    `json:"trailing_stop_pct,omitempty" yaml:"trailing_stop_pct,omitempty"`
	ByAsset         map[string]HoldingOverride `json:"by_asset,omitempty" yaml:"by_asset,omitempty"`
	Adopt           string                     `json:"adopt,omitempty" yaml:"adopt,omitempty"`
	CooldownBars    int                        `json:"cooldown_bars,omitempty" yaml:"cooldown_bars,omitempty"`
}

func (h HoldingConfig) HasStopProtection() bool {
	if h.StopLossPct > 0 || h.TrailingStopPct > 0 {
		return true
	}
	for _, o := range h.ByAsset {
		if (o.StopLossPct != nil && *o.StopLossPct > 0) || (o.TrailingStopPct != nil && *o.TrailingStopPct > 0) {
			return true
		}
	}
	return false
}

type TransitionRule struct {
	ExitSteps int     `json:"exit_steps,omitempty" yaml:"exit_steps,omitempty"`
	Ratio     float64 `json:"ratio,omitempty" yaml:"ratio,omitempty"`
}
type TransitionConfig struct {
	Mode            string                    `json:"mode,omitempty" yaml:"mode,omitempty"`
	ExitSteps       int                       `json:"exit_steps,omitempty" yaml:"exit_steps,omitempty"`
	Basis           string                    `json:"basis,omitempty" yaml:"basis,omitempty"`
	PeriodBars      int                       `json:"period_bars,omitempty" yaml:"period_bars,omitempty"`
	Startup         string                    `json:"startup,omitempty" yaml:"startup,omitempty"`
	Sizing          string                    `json:"sizing,omitempty" yaml:"sizing,omitempty"`
	OnReselect      string                    `json:"on_reselect,omitempty" yaml:"on_reselect,omitempty"`
	Ratio           float64                   `json:"ratio,omitempty" yaml:"ratio,omitempty"`
	FinalThreshold  float64                   `json:"final_threshold,omitempty" yaml:"final_threshold,omitempty"`
	Alpha           float64                   `json:"alpha,omitempty" yaml:"alpha,omitempty"`
	EntryWindowBars int                       `json:"entry_window_bars,omitempty" yaml:"entry_window_bars,omitempty"`
	ByAsset         map[string]TransitionRule `json:"by_asset,omitempty" yaml:"by_asset,omitempty"`
}

const DefaultAllocationRiskWindow = 20

type AllocationConfig struct {
	Method           string             `json:"method,omitempty" yaml:"method,omitempty"`
	VolatilityColumn string             `json:"volatility_column,omitempty" yaml:"volatility_column,omitempty"`
	BetaColumn       string             `json:"beta_column,omitempty" yaml:"beta_column,omitempty"`
	RiskWindow       int                `json:"risk_window,omitempty" yaml:"risk_window,omitempty"`
	Shrinkage        float64            `json:"shrinkage,omitempty" yaml:"shrinkage,omitempty"`
	RiskAversion     float64            `json:"risk_aversion,omitempty" yaml:"risk_aversion,omitempty"`
	ReserveRatio     float64            `json:"reserve_ratio,omitempty" yaml:"reserve_ratio,omitempty"`
	FixedNotional    float64            `json:"fixed_notional,omitempty" yaml:"fixed_notional,omitempty"`
	VolTarget        float64            `json:"vol_target,omitempty" yaml:"vol_target,omitempty"`
	AssetCap         float64            `json:"asset_cap,omitempty" yaml:"asset_cap,omitempty"`
	GroupCaps        map[string]float64 `json:"group_caps,omitempty" yaml:"group_caps,omitempty"`
	TurnoverLimit    float64            `json:"turnover_limit,omitempty" yaml:"turnover_limit,omitempty"`
	DriftThreshold   float64            `json:"drift_threshold,omitempty" yaml:"drift_threshold,omitempty"`
	NetCap           float64            `json:"net_cap,omitempty" yaml:"net_cap,omitempty"`
	BetaCap          float64            `json:"beta_cap,omitempty" yaml:"beta_cap,omitempty"`
}

func (a AllocationConfig) EffectiveRiskWindow() int {
	if a.RiskWindow >= 2 {
		return a.RiskWindow
	}
	return DefaultAllocationRiskWindow
}

func (a AllocationConfig) EffectiveRiskAversion() float64 {
	if a.RiskAversion > 0 && stats.IsFinite(a.RiskAversion) {
		return a.RiskAversion
	}
	return 1.0
}

func (a AllocationConfig) IsCovarianceMethod() bool {
	switch a.Method {
	case "erc", "risk-parity", "hrp", "min-variance", "mean-variance":
		return true
	}
	return false
}

func (a AllocationConfig) NeedsRiskInput() bool {
	return a.Method == "inverse-volatility" || a.Method == "vol-target" || a.IsCovarianceMethod()
}

type PortfolioPolicyConfig struct {
	Policy        string           `json:"policy"`
	PolicyParams  json.RawMessage  `json:"policy_params,omitempty"`
	Rebalance     RebalanceConfig  `json:"rebalance"`
	Selection     SelectionConfig  `json:"selection"`
	Holding       HoldingConfig    `json:"holding"`
	Transition    TransitionConfig `json:"transition"`
	Allocation    AllocationConfig `json:"allocation"`
	LongNotional  float64          `json:"long_notional"`
	ShortNotional float64          `json:"short_notional"`
}

func (c PortfolioPolicyConfig) EffectiveDriftThreshold() float64 {
	if c.Allocation.DriftThreshold > 0 {
		return c.Allocation.DriftThreshold
	}
	return c.Rebalance.DriftThreshold
}

func ClonePortfolioPolicyConfig(c PortfolioPolicyConfig) PortfolioPolicyConfig {
	c.PolicyParams = append(json.RawMessage(nil), c.PolicyParams...)
	if c.Selection.LongMinScore != nil {
		v := *c.Selection.LongMinScore
		c.Selection.LongMinScore = &v
	}
	if c.Selection.ShortMaxScore != nil {
		v := *c.Selection.ShortMaxScore
		c.Selection.ShortMaxScore = &v
	}
	c.Selection.GroupQuota = maps.Clone(c.Selection.GroupQuota)
	c.Holding.ByAsset = maps.Clone(c.Holding.ByAsset)
	for name, o := range c.Holding.ByAsset {
		if o.MinBars != nil {
			v := *o.MinBars
			o.MinBars = &v
		}
		if o.MaxBars != nil {
			v := *o.MaxBars
			o.MaxBars = &v
		}
		if o.MinDuration != nil {
			v := *o.MinDuration
			o.MinDuration = &v
		}
		if o.MaxDuration != nil {
			v := *o.MaxDuration
			o.MaxDuration = &v
		}
		if o.StopLossPct != nil {
			v := *o.StopLossPct
			o.StopLossPct = &v
		}
		if o.TrailingStopPct != nil {
			v := *o.TrailingStopPct
			o.TrailingStopPct = &v
		}
		c.Holding.ByAsset[name] = o
	}
	c.Transition.ByAsset = maps.Clone(c.Transition.ByAsset)
	c.Allocation.GroupCaps = maps.Clone(c.Allocation.GroupCaps)
	return c
}
func positiveDuration(v string) error {
	if v == "" {
		return nil
	}
	d, e := time.ParseDuration(v)
	if e != nil || d <= 0 {
		return errors.New("factor: duration must be positive")
	}
	return nil
}
func validateHolding(r HoldingRule) error {
	if r.MinBars < 0 || r.MaxBars < 0 || r.MaxBars > 0 && r.MinBars > r.MaxBars {
		return errors.New("factor: invalid holding bars")
	}
	if r.MinBars > 0 && r.MinDuration != "" || r.MaxBars > 0 && r.MaxDuration != "" {
		return errors.New("factor: holding bars and duration conflict")
	}
	if e := positiveDuration(r.MinDuration); e != nil {
		return e
	}
	if e := positiveDuration(r.MaxDuration); e != nil {
		return e
	}
	if r.MinDuration != "" && r.MaxDuration != "" {
		a, _ := time.ParseDuration(r.MinDuration)
		b, _ := time.ParseDuration(r.MaxDuration)
		if a > b {
			return errors.New("factor: minimum holding exceeds maximum")
		}
	}
	if !stats.IsFinite(r.StopLossPct) || r.StopLossPct < 0 || r.StopLossPct >= 1 {
		return errors.New("factor: stop_loss_pct must be in [0,1)")
	}
	if !stats.IsFinite(r.TrailingStopPct) || r.TrailingStopPct < 0 || r.TrailingStopPct >= 1 {
		return errors.New("factor: trailing_stop_pct must be in [0,1)")
	}
	return nil
}
func NormalizePortfolioPolicyConfig(c PortfolioPolicyConfig) (PortfolioPolicyConfig, error) {
	c = ClonePortfolioPolicyConfig(c)
	if c.Policy == "" {
		c.Policy = "lifecycle-v1"
	}
	if c.Policy != "lifecycle-v1" {
		if len(c.PolicyParams) > 0 && !json.Valid(c.PolicyParams) {
			return c, errors.New("factor: invalid custom policy parameters")
		}
		return c, nil
	}
	if c.LongNotional < 0 || c.ShortNotional < 0 || c.LongNotional+c.ShortNotional <= 0 {
		return c, errors.New("factor: policy requires positive side budget")
	}
	r := &c.Rebalance
	if err := normalizeRebalance(r); err != nil {
		return c, err
	}
	s := &c.Selection
	if err := validateSelection(s); err != nil {
		return c, err
	}
	h := &c.Holding
	if err := validateHoldingConfig(h); err != nil {
		return c, err
	}
	t := &c.Transition
	if err := normalizeTransition(t, r, h); err != nil {
		return c, err
	}
	a := &c.Allocation
	if err := normalizeAllocation(a, r); err != nil {
		return c, err
	}
	// Marshal rejects every NaN/Inf, including deeply nested custom values.
	if _, err := json.Marshal(c); err != nil {
		return c, err
	}
	return c, nil
}

// normalizeRebalance validates the rebalance schedule and defaults an unset one to every bar.
func normalizeRebalance(r *RebalanceConfig) error {
	if r.EveryBars < 0 || r.Phase < 0 {
		return errors.New("factor: negative rebalance interval/phase")
	}
	if !stats.IsFinite(r.DriftThreshold) || r.DriftThreshold < 0 || r.DriftThreshold >= 1 {
		return errors.New("factor: rebalance drift_threshold must be in [0,1)")
	}
	count := 0
	for _, v := range []bool{r.EveryBars > 0, r.Duration != "", r.Calendar != ""} {
		if v {
			count++
		}
	}
	if count > 1 {
		return errors.New("factor: rebalance bars, duration and calendar conflict")
	}
	if count == 0 {
		r.EveryBars = 1
	}
	if r.EveryBars > 0 && r.Phase >= r.EveryBars {
		return errors.New("factor: rebalance phase outside interval")
	}
	if err := positiveDuration(r.Duration); err != nil {
		return err
	}
	if r.Calendar != "" {
		if r.Anchor != 0 || r.Phase != 0 {
			return errors.New("factor: civil calendar does not use bar anchor/phase; use custom schedule")
		}
		if r.Calendar != "daily" && r.Calendar != "weekly" && r.Calendar != "monthly" {
			return errors.New("factor: unknown calendar schedule")
		}
		if r.CalendarVersion == "" {
			return errors.New("factor: calendar version required")
		}
		if r.Timezone == "" {
			r.Timezone = "UTC"
		}
		if _, err := time.LoadLocation(r.Timezone); err != nil {
			return err
		}
	}
	return nil
}

// validateSelection validates the selector and defaults MissingScores.
func validateSelection(s *SelectionConfig) error {
	if s.LongK < 0 || s.ShortK < 0 || s.RetainRank < 0 || s.Dropout < 0 || s.LongQuantile < 0 || s.LongQuantile > 1 || s.ShortQuantile < 0 || s.ShortQuantile > 1 || s.LongQuantile > 0 && s.LongK > 0 || s.ShortQuantile > 0 && s.ShortK > 0 {
		return errors.New("factor: invalid selector")
	}
	for _, q := range s.GroupQuota {
		if q < 0 {
			return errors.New("factor: negative group quota")
		}
	}
	if s.MissingScores == "" {
		s.MissingScores = "skip"
	}
	if s.MissingScores != "skip" && s.MissingScores != "shrink" && s.MissingScores != "cash" {
		return errors.New("factor: unknown missing score behavior")
	}
	if s.LongMinScore != nil && (!stats.IsFinite(*s.LongMinScore)) {
		return errors.New("factor: non-finite long_min_score")
	}
	if s.ShortMaxScore != nil && (!stats.IsFinite(*s.ShortMaxScore)) {
		return errors.New("factor: non-finite short_max_score")
	}
	if s.UnfilledSlotPolicy != "" && s.UnfilledSlotPolicy != "cash" && s.UnfilledSlotPolicy != "rescale" {
		return errors.New("factor: unknown unfilled slot policy")
	}
	return nil
}

// validateHoldingConfig validates the base holding rule and every per-asset override.
func validateHoldingConfig(h *HoldingConfig) error {
	baseRule := HoldingRule{
		MinBars:         h.MinBars,
		MaxBars:         h.MaxBars,
		MinDuration:     h.MinDuration,
		MaxDuration:     h.MaxDuration,
		StopLossPct:     h.StopLossPct,
		TrailingStopPct: h.TrailingStopPct,
	}
	if err := validateHolding(baseRule); err != nil {
		return err
	}
	if h.CooldownBars < 0 || h.Adopt != "" && h.Adopt != "adopt" && h.Adopt != "reject" {
		return errors.New("factor: invalid adoption/cooldown")
	}
	for name, override := range h.ByAsset {
		if name == "" {
			return errors.New("factor: empty asset override")
		}
		rule := baseRule
		if override.MinBars != nil {
			rule.MinBars = *override.MinBars
			rule.MinDuration = ""
		}
		if override.MaxBars != nil {
			rule.MaxBars = *override.MaxBars
			rule.MaxDuration = ""
		}
		if override.MinDuration != nil {
			rule.MinDuration = *override.MinDuration
			rule.MinBars = 0
		}
		if override.MaxDuration != nil {
			rule.MaxDuration = *override.MaxDuration
			rule.MaxBars = 0
		}
		if override.StopLossPct != nil {
			rule.StopLossPct = *override.StopLossPct
		}
		if override.TrailingStopPct != nil {
			rule.TrailingStopPct = *override.TrailingStopPct
		}
		if override.MinBars != nil && override.MinDuration != nil || override.MaxBars != nil && override.MaxDuration != nil {
			return errors.New("factor: asset override bars and duration conflict")
		}
		if err := validateHolding(rule); err != nil {
			return err
		}
	}
	return nil
}

// normalizeTransition validates the transition mode and defaults its fields.
func normalizeTransition(t *TransitionConfig, r *RebalanceConfig, h *HoldingConfig) error {
	if t.Mode == "" {
		t.Mode = "direct"
	}
	if t.Mode != "linear-exit" && t.ExitSteps != 0 || t.Mode != "geometric" && (t.Ratio != 0 || t.FinalThreshold != 0) || t.Mode != "target-step" && t.Alpha != 0 || t.Mode != "cohort" && (t.PeriodBars != 0 || t.Startup != "" || t.Sizing != "" || t.EntryWindowBars != 0) {
		return errors.New("factor: transition field unused by selected mode")
	}
	if len(t.ByAsset) > 0 && t.Mode != "linear-exit" && t.Mode != "geometric" {
		return errors.New("factor: per-asset transition unused by selected mode")
	}
	switch t.Mode {
	case "direct", "cohort", "target-step":
		if t.Basis != "" {
			return errors.New("factor: transition basis unused in selected mode")
		}
	case "linear-exit", "geometric":
		if t.Basis != "quantity" && t.Basis != "weight" {
			return errors.New("factor: exit requires quantity or weight basis")
		}
	default:
		return fmt.Errorf("factor: unknown transition %s", t.Mode)
	}
	if err := validateTransitionParams(t); err != nil {
		return err
	}
	if err := normalizeTransitionReselect(t); err != nil {
		return err
	}
	return normalizeTransitionCohort(t, r, h)
}

// validateTransitionParams checks the per-mode numeric parameters.
func validateTransitionParams(t *TransitionConfig) error {
	if t.Mode == "linear-exit" && t.ExitSteps <= 0 {
		return errors.New("factor: linear exit requires positive steps")
	}
	if t.Mode == "geometric" {
		if t.Ratio <= 0 || t.Ratio >= 1 || t.FinalThreshold <= 0 || t.FinalThreshold >= 1 {
			return errors.New("factor: geometric requires ratio and terminal threshold in (0,1)")
		}
	}
	if t.Mode == "target-step" && (t.Alpha <= 0 || t.Alpha > 1) {
		return errors.New("factor: target-step alpha must be in (0,1]")
	}
	if t.ExitSteps < 0 || t.PeriodBars < 0 || t.EntryWindowBars < 0 {
		return errors.New("factor: negative transition interval")
	}
	return nil
}

// normalizeTransitionReselect validates OnReselect and defaults it for exit modes.
func normalizeTransitionReselect(t *TransitionConfig) error {
	if t.Mode != "linear-exit" && t.Mode != "geometric" && t.OnReselect != "" {
		return errors.New("factor: reselection field unused by selected transition")
	}
	if t.OnReselect == "" && (t.Mode == "linear-exit" || t.Mode == "geometric") {
		t.OnReselect = "restore"
	}
	if t.OnReselect != "" && !strings.Contains("|restore|resume|finish|new-cohort|", "|"+t.OnReselect+"|") {
		return errors.New("factor: invalid reselection behavior")
	}
	return nil
}

// normalizeTransitionCohort validates and defaults the cohort mode and the per-asset exit overrides.
func normalizeTransitionCohort(t *TransitionConfig, r *RebalanceConfig, h *HoldingConfig) error {
	if t.Mode == "cohort" {
		if r.EveryBars <= 0 || t.PeriodBars <= 0 || t.PeriodBars%r.EveryBars != 0 {
			return errors.New("factor: cohort period must be an integer multiple of every_bars")
		}
		if h.MinBars > t.PeriodBars || h.MinDuration != "" {
			return errors.New("factor: cohort/minimum holding conflict")
		}
		if t.Startup == "" {
			t.Startup = "gradual"
		}
		if t.Startup != "gradual" && t.Startup != "seed-all" {
			return errors.New("factor: invalid cohort startup")
		}
		if t.Sizing == "" {
			t.Sizing = "entry-nav"
		}
		if t.Sizing != "entry-nav" && t.Sizing != "current-nav" {
			return errors.New("factor: invalid cohort sizing")
		}
		if t.EntryWindowBars == 0 {
			t.EntryWindowBars = r.EveryBars
		}
	}
	for _, v := range t.ByAsset {
		if v.ExitSteps < 0 || v.Ratio < 0 || v.Ratio >= 1 || t.Mode != "linear-exit" && v.ExitSteps != 0 || t.Mode != "geometric" && v.Ratio != 0 {
			return errors.New("factor: invalid asset exit steps")
		}
	}
	return nil
}

// normalizeAllocation validates the allocation sizing and defaults its fields.
func normalizeAllocation(a *AllocationConfig, r *RebalanceConfig) error {
	if a.Method == "" {
		a.Method = "equal"
	}
	if a.Method == "risk-parity" {
		a.Method = "erc"
	}
	if a.VolatilityColumn != "" && strings.TrimSpace(a.VolatilityColumn) == "" || a.BetaColumn != "" && strings.TrimSpace(a.BetaColumn) == "" {
		return errors.New("factor: allocation column name cannot be blank")
	}
	a.VolatilityColumn = strings.TrimSpace(a.VolatilityColumn)
	a.BetaColumn = strings.TrimSpace(a.BetaColumn)
	if a.Method != "fixed-notional" && a.FixedNotional != 0 || a.Method != "vol-target" && a.VolTarget != 0 || a.Method != "mean-variance" && a.RiskAversion != 0 {
		return errors.New("factor: allocation sizing field unused by selected method")
	}
	if a.RiskWindow < 0 || a.RiskWindow == 1 || a.RiskWindow > 10000 {
		return errors.New("factor: invalid allocation risk_window")
	}
	if !stats.IsFinite(a.Shrinkage) || a.Shrinkage < 0 || a.Shrinkage > 1 {
		return errors.New("factor: invalid allocation shrinkage")
	}
	if !stats.IsFinite(a.RiskAversion) || a.RiskAversion < 0 {
		return errors.New("factor: invalid allocation risk_aversion")
	}
	if err := validateAllocationMethod(a); err != nil {
		return err
	}
	return validateAllocationLimits(a, r)
}

// validateAllocationMethod checks the allocation method and its required sizing field.
func validateAllocationMethod(a *AllocationConfig) error {
	switch a.Method {
	case "equal", "score", "inverse-volatility", "erc", "hrp", "min-variance", "mean-variance":
	case "fixed-notional":
		if a.FixedNotional <= 0 {
			return errors.New("factor: fixed notional must be positive")
		}
	case "vol-target":
		if a.VolTarget <= 0 {
			return errors.New("factor: vol target must be positive")
		}
	default:
		return errors.New("factor: unknown allocation method")
	}
	return nil
}

// validateAllocationLimits checks the allocation constraints and reconciles the drift threshold.
func validateAllocationLimits(a *AllocationConfig, r *RebalanceConfig) error {
	if a.ReserveRatio < 0 || a.ReserveRatio >= 1 || a.AssetCap < 0 || a.TurnoverLimit < 0 || a.NetCap < 0 || a.BetaCap < 0 {
		return errors.New("factor: invalid allocation constraints")
	}
	if !stats.IsFinite(a.DriftThreshold) || a.DriftThreshold < 0 || a.DriftThreshold >= 1 {
		return errors.New("factor: allocation drift_threshold must be in [0,1)")
	}
	if r.DriftThreshold > 0 && a.DriftThreshold > 0 && r.DriftThreshold != a.DriftThreshold {
		return errors.New("factor: conflicting rebalance and allocation drift_threshold")
	}
	if a.DriftThreshold == 0 && r.DriftThreshold > 0 {
		a.DriftThreshold = r.DriftThreshold
	}
	for _, v := range a.GroupCaps {
		if v < 0 {
			return errors.New("factor: negative group cap")
		}
	}
	return nil
}
