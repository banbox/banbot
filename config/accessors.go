package config

import (
	"fmt"
	"math"
	"strings"

	"github.com/banbox/banbot/colls"
	"github.com/banbox/banbot/core"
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

// FreshEquity reports whether the backtest equity (curve and bankruptcy check) is read from the open orders now
// (BtFeatureLevel 12). Default on; only an explicit bt_fresh_equity: false selects the legacy cached-UnrealizedPOL curve.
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

func (c *Config) validateBtRules() *errs.Error {
	switch c.BTRulesBeforeFirst {
	case "", BtRulesRelaxed, BtRulesEarliest:
	default:
		return errs.NewMsg(core.ErrBadConfig, "bt_rules_before_first must be %s or %s, got %q", BtRulesRelaxed, BtRulesEarliest, c.BTRulesBeforeFirst)
	}
	if c.BTRulesFloorNotional < 0 || c.BTRulesFloorQty < 0 || math.IsNaN(c.BTRulesFloorNotional) || math.IsNaN(c.BTRulesFloorQty) {
		return errs.NewMsg(core.ErrBadConfig, "bt_rules_floor_notional and bt_rules_floor_qty must be >= 0")
	}
	return nil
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
	return fmt.Sprintf("signal_push{enable:%v addr:%s accounts:%v strategies:%v max_delay_secs:%d}",
		c.Enable, c.Addr, c.Accounts, c.Strategies, c.MaxDelaySecs)
}
