package config

import (
	"fmt"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
)

// StaticPairs returns the explicit pair names of this configuration (`pairs` and `run_policy[].pairs`, as
// written) and whether a policy still selects instruments by a universe: a policy without its own pairs that
// has a universe, or that has no pairs to fall back to in `pairs`. Whether a market produces dynamically is
// decided per (policy, market) by goods.RefreshSelection; this answers only for the names written here.
func (c *Config) StaticPairs() ([]string, bool) {
	if c == nil {
		return nil, false
	}
	res := make([]string, 0, len(c.Pairs))
	res = append(res, c.Pairs...)
	dynamic := false
	for _, p := range c.TimeSeriesPolicies() {
		switch {
		case p == nil:
			dynamic = dynamic || len(c.Pairs) == 0
		case len(p.Pairs) > 0:
			res = append(res, p.Pairs...)
		case p.Universe != nil || len(c.Pairs) == 0:
			dynamic = true
		}
	}
	if len(res) == 0 {
		return nil, false
	}
	res, _ = colls.UniqueItems(res)
	return res, dynamic
}

func (p *StratPerfConfig) Validate() {
	if p.MinOdNum < 5 {
		p.MinOdNum = 5
	}
	if p.MaxOdNum == 0 {
		p.MaxOdNum = 30
	} else if p.MaxOdNum < 8 {
		p.MaxOdNum = 8
	}
	if p.MinJobNum == 0 {
		p.MinJobNum = 10
	} else if p.MinJobNum < 7 {
		p.MinJobNum = 7
	}
	if p.MidWeight == 0 {
		p.MidWeight = 0.3
	}
	if p.BadWeight == 0 {
		p.BadWeight = 0.15
	}
}

func (c *Config) DumpYaml() ([]byte, *errs.Error) {
	data, err_ := core.MarshalYaml(c)
	if err_ != nil {
		return nil, errs.New(errs.CodeMarshalFail, err_)
	}
	return data, nil
}

func (c *Config) HashCode() (string, *errs.Error) {
	cfgData, err2 := c.DumpYaml()
	if err2 != nil {
		return "", err2
	}
	return utils.MD5(cfgData)[:10], nil
}

func (c *Config) Strats() []string {
	resMap := make(map[string]bool)
	var result = make([]string, 0, 4)
	for _, p := range c.Policies {
		if _, ok := resMap[p.Name]; !ok {
			resMap[p.Name] = true
			result = append(result, p.Name)
		}
	}
	return result
}

func (c *Config) RunTimeFrames() []string {
	resMap := make(map[string]bool)
	var result = make([]string, 0, 4)
	var requireRoot = false
	for _, p := range c.Policies {
		if len(p.RunTimeframes) == 0 {
			requireRoot = true
			continue
		}
		for _, tf := range p.RunTimeframes {
			if _, ok := resMap[tf]; !ok {
				resMap[tf] = true
				result = append(result, tf)
			}
		}
	}
	if requireRoot {
		for _, tf := range c.RunTimeframes {
			if _, ok := resMap[tf]; !ok {
				resMap[tf] = true
				result = append(result, tf)
			}
		}
	}
	return result
}

func (c *Config) ShowPairs() string {
	var showPairs string
	if len(c.Pairs) > 0 {
		if len(c.Pairs) == 1 {
			showPairs = c.Pairs[0]
		} else {
			showPairs = fmt.Sprintf("num_%d", len(c.Pairs))
		}
	} else if len(c.PairFilters) > 0 {
		for _, f := range c.PairFilters {
			if f.Name == "OffsetFilter" {
				limit := utils.GetMapVal(f.Items, "limit", 0)
				if limit > 0 {
					showPairs = fmt.Sprintf("top_%d", limit)
				} else {
					rate := utils.GetMapVal(f.Items, "rate", float64(0))
					showPairs = fmt.Sprintf("top_%.0f", rate*100)
				}
			}
		}
	}
	return showPairs
}

// Values of bt_compat and bt_bar_order.
const (
	BtCompatV09      = "v0.9"
	BtBarOrderHash   = "hash"
	BtBarOrderSymbol = "symbol"
)

func (c *Config) compatV09() bool {
	return c != nil && c.BTCompat == BtCompatV09
}

// LegacyIntrabar reports bt_legacy_intrabar: the pre-v0.4.2 intra-bar price path. It is deliberately not part of
// the bt_compat preset: v0.9.x runs its default path (the one used here without the flag), and the flag is the
// even older path of earlier releases.
func (c *Config) LegacyIntrabar() bool {
	return c != nil && c.BTLegacyIntrabar
}

// VolumeCapRate is bt_volume_cap_pct as a fraction (0 = off). The bt_compat preset (v0.9.x) never caps.
func (c *Config) VolumeCapRate() float64 {
	if c == nil || c.BTVolumeCapPct <= 0 || c.compatV09() {
		return 0
	}
	return c.BTVolumeCapPct / 100
}

// IntrabarAdverse reports bt_intrabar_policy: adverse. The bt_compat preset (v0.9.x) is always legacy.
func (c *Config) IntrabarAdverse() bool {
	return c != nil && c.BTIntrabarPolicy != "legacy" && !c.compatV09()
}

// IntrabarAdverseTFDefault is the default of bt_intrabar_adverse_tf.
const IntrabarAdverseTFDefault = "5m"

// IntrabarAdverseTF is the effective resolution of the adverse ruling (bt_intrabar_adverse_tf): "5m" when unset, ""
// for the whole bar (bar / 0). It does not say whether the ruling applies at all (IntrabarAdverse).
func (c *Config) IntrabarAdverseTF() string {
	if c == nil {
		return IntrabarAdverseTFDefault
	}
	switch tf := strings.TrimSpace(c.BTIntrabarAdverseTF); tf {
	case "":
		return IntrabarAdverseTFDefault
	case "bar", "0":
		return ""
	default:
		return tf
	}
}

// validateIntrabarAdverseTF checks bt_intrabar_adverse_tf: empty, bar, 0 or a valid period.
func (c *Config) validateIntrabarAdverseTF() error {
	if c == nil {
		return nil
	}
	tf := c.IntrabarAdverseTF()
	if tf == "" {
		return nil
	}
	if secs, err := utils.ParseTimeFrame(tf); err != nil || secs <= 0 {
		return NewIssue(CodeInvalidValue, "bt_intrabar_adverse_tf", "bt_intrabar_adverse_tf %q is not a valid period (use e.g. 1m, 5m, 15m, or bar / 0 for the whole bar)", c.BTIntrabarAdverseTF)
	}
	return nil
}

// ReservePendingMargin reports bt_reserve_pending_margin, the optional strict mode that submits pending entries against
// the balance (default off: pending orders may exceed the available balance by design); the bt_compat preset never reserves.
func (c *Config) ReservePendingMargin() bool {
	return c != nil && c.BTReservePendingMargin && !c.compatV09()
}

// LiquidationIntrabar reports bt_liquidation_intrabar; the bt_compat preset (v0.9.x) tests closes only.
func (c *Config) LiquidationIntrabar() bool {
	return c != nil && (c.BTLiquidationIntrabar == nil || *c.BTLiquidationIntrabar) && !c.compatV09()
}

// LegacyExitPrice reports bt_legacy_exit_price or the bt_compat preset: exits are booked at the simulated fill price
// without rounding to the price tick (v0.9.x rounded entries only).
func (c *Config) LegacyExitPrice() bool {
	return c != nil && (c.BTLegacyExitPrice || c.compatV09())
}

// LegacyOpenEquity reports bt_legacy_open_equity or the bt_compat preset: the equity curve is the wallet balance plus
// the open orders' profit (entry fees counted twice), as in v0.9.x.
func (c *Config) LegacyOpenEquity() bool {
	return c != nil && (c.BTLegacyOpenEquity || c.compatV09())
}

// LegacyEquitySampling reports bt_legacy_equity_sampling or the bt_compat preset: the equity curve is sampled right
// after the first bar of each bar time (the other symbols of that time are still marked at the previous close), as in
// v0.9.x.
func (c *Config) LegacyEquitySampling() bool {
	return c != nil && (c.BTLegacyEquitySampling || c.compatV09())
}

// LegacyStability reports bt_legacy_stability or the bt_compat preset: the stability score keeps the v0.9.x drawdown
// normalisation scale (a typo that makes the score meaningless).
func (c *Config) LegacyStability() bool {
	return c != nil && (c.BTLegacyStability || c.compatV09())
}

// LegacyTfScore reports bt_legacy_tf_score or the bt_compat preset: the pairs of a fixed pool are removed by the
// K-line score (min_tf_score) even when the policy has a single run timeframe, as in v0.9.x. Off, a fixed pool
// with one candidate timeframe keeps every pair (see FixedPool).
func (c *Config) LegacyTfScore() bool {
	return c != nil && (c.BTLegacyTfScore || c.compatV09())
}

// LegacyDateGroups reports bt_legacy_date_groups or the bt_compat preset: the report's Date table groups orders by
// their entry time, as v0.9.x did. Off, it groups by exit time, the day the profit is realised.
func (c *Config) LegacyDateGroups() bool {
	return c != nil && (c.BTLegacyDateGroups || c.compatV09())
}

// FixedPool reports whether the pairs of a policy are the ones the user named and no filter selects them: the
// policy lists `pairs` itself, or it inherits the top-level `pairs` and neither `pairlists` nor
// `pairmgr.force_filters` narrows or extends them, and the policy has no `filters`.
func (c *Config) FixedPool(pol *RunPolicyConfig) bool {
	if c == nil || pol == nil || len(pol.Filters) > 0 {
		return false
	}
	if len(pol.Pairs) > 0 {
		return true
	}
	return len(c.Pairs) > 0 && len(c.PairFilters) == 0 && (c.PairMgr == nil || !c.PairMgr.ForceFilters)
}

// LegacyOrderMetrics reports bt_legacy_order_metrics (old order drawdown statistics; effective only under strict
// historical replay). Not part of the bt_compat preset: it is off by default in v0.9.x.
func (c *Config) LegacyOrderMetrics() bool {
	return c != nil && c.BTLegacyOrderMetrics
}

// LegacyApproxFunding reports bt_legacy_approx_funding (unilateral long-only bt_funding_apr). Not part of the
// bt_compat preset: v0.9.x already charges symmetrically.
func (c *Config) LegacyApproxFunding() bool {
	return c != nil && c.BTLegacyApproxFunding
}

// BarOrderSymbol reports whether symbols due on the same bar run in ascending symbol order (bt_bar_order: symbol)
// instead of the neutral priority hash. Not part of the bt_compat preset: v0.9.x backtests already use the hash.
func (c *Config) BarOrderSymbol() bool {
	return c != nil && c.BTBarOrder == BtBarOrderSymbol
}

// FreshEquity reports whether the backtest equity (curve and bankruptcy check) is read from the open orders now
// (BtFeatureLevel 12). Default on, as in v0.9.x, so not part of the bt_compat preset; bt_fresh_equity: false
// restores the cached-UnrealizedPOL curve of earlier releases.
func (c *Config) FreshEquity() bool {
	return c == nil || c.BTFreshEquity == nil || *c.BTFreshEquity
}

// Values of bt_rules_before_first.
const (
	BtRulesRelaxed  = "relaxed"
	BtRulesEarliest = "earliest"
)

// RulesBeforeFirst is the bt_rules_before_first policy (BtFeatureLevel 18): what a backtest applies at times before
// the earliest stored rule version of an instrument. The default is BtRulesRelaxed.
func (c *Config) RulesBeforeFirst() string {
	if c == nil || c.BTRulesBeforeFirst == "" {
		return BtRulesRelaxed
	}
	return c.BTRulesBeforeFirst
}

// SplitTimeFrames split comma-separated timeframes string to []string
func SplitTimeFrames(timeframes string) []string {
	if timeframes == "" {
		return []string{}
	}
	parts := strings.Split(timeframes, ",")
	result := make([]string, 0, len(parts))
	for _, tf := range parts {
		tf = strings.TrimSpace(tf)
		if tf != "" {
			result = append(result, tf)
		}
	}
	return result
}

// String never includes the secret, so a logged config can not leak it.
func (c *SignalPushConfig) String() string {
	if c == nil {
		return "signal_push<nil>"
	}
	return fmt.Sprintf("signal_push{enable:%v addr:%s api_url:%s accounts:%v strategies:%v max_delay_secs:%d}",
		c.Enable, c.Addr, c.APIURL, c.Accounts, c.Strategies, c.MaxDelaySecs)
}
