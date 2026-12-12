package config

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg/errs"
)

func LoadRuntimeSnapshot(args *CmdArgs) (*Snapshot, *errs.Error) {
	if args == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "command arguments are required")
	}
	input := *args
	dataDir := ResolveDataDir(input.DataDir)
	if dataDir == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime data directory is required")
	}
	dataDir, pathErr := filepath.Abs(dataDir)
	if pathErr != nil {
		return nil, errs.New(core.ErrBadConfig, pathErr)
	}
	snapshot := NewSnapshotWithDirs(nil, dataDir, os.Getenv("BanStratDir"))
	input.Configs = nil
	if !input.NoDefault {
		for _, name := range []string{"config.yml", "config.local.yml"} {
			path := filepath.Join(dataDir, name)
			if _, err := os.Stat(path); err == nil {
				input.Configs = append(input.Configs, path)
			}
		}
	}
	for _, path := range args.Configs {
		input.Configs = append(input.Configs, snapshot.ParsePath(path))
	}
	input.NoDefault, input.Inited = true, true
	if input.RawPairs != "" {
		input.Pairs = utils.SplitSolid(input.RawPairs, ",", true)
	}
	if input.RawTimeFrames != "" {
		input.TimeFrames = utils.SplitSolid(input.RawTimeFrames, ",", true)
	}
	cfg, err := GetConfig(&input, false)
	if err != nil {
		return nil, err
	}
	if err := cfg.NormalizeRuntime(); err != nil {
		return nil, err
	}
	snapshot.value = cloneSnapshotConfig(cfg)
	location, locationErr := cfg.ResolveDisplayLocation(input.TimeZone)
	if locationErr != nil {
		return nil, errs.New(core.ErrBadConfig, locationErr)
	}
	snapshot.location = location
	return snapshot, nil
}

func (s *Snapshot) ParsePath(path string) string {
	if strings.HasPrefix(path, "$") || strings.HasPrefix(path, "@") {
		return filepath.Join(s.DataDir, strings.TrimLeft(path, "$@\\/"))
	}
	return path
}

func (s *Snapshot) DefaultAccount() string {
	if s == nil || s.value == nil || s.value.Env != core.RunEnvProd {
		return "default"
	}
	for _, name := range slices.Sorted(maps.Keys(s.value.Accounts)) {
		if account := s.value.Accounts[name]; account != nil && !account.NoTrade {
			return name
		}
	}
	return ""
}

func (s *Snapshot) Location() *time.Location {
	if s != nil && s.location != nil {
		return s.location
	}
	return btime.HostLocation()
}

func (c *Config) NormalizeRuntime() *errs.Error {
	if err := validateTimeSeriesPolicies(c.RunPolicy); err != nil {
		return err
	}
	if c.Env == "" {
		c.Env = core.RunEnvDryRun
	}
	if err := c.validateBtRules(); err != nil {
		return err
	}
	if err := c.NormalizeMarkets(); err != nil {
		return err
	}
	if err := c.normalizeMarginModes(); err != nil {
		return errs.NewMsg(core.ErrBadConfig, "%s", err.Error())
	}
	for _, item := range []struct {
		value    *int
		fallback int
	}{
		{&c.LimitVolSecs, 10}, {&c.PutLimitSecs, 180}, {&c.AccountPullSecs, 60},
		{&c.ConcurNum, 2}, {&c.CloseOnStuck, 20}, {&c.OrderBarMax, 500}, {&c.FatalStopHours, 8},
	} {
		if *item.value == 0 {
			*item.value = item.fallback
		}
	}
	for _, item := range []struct {
		value    *float64
		fallback float64
	}{
		{&c.MarginAddRate, 0.66}, {&c.OpenVolRate, 1}, {&c.MinOpenRate, 0.5}, {&c.BTNetCost, 15},
	} {
		if *item.value == 0 {
			*item.value = item.fallback
		}
	}
	if c.OdBookTtl == 0 {
		c.OdBookTtl = 500
	}
	if c.NTPLangCode == "" {
		c.NTPLangCode = "none"
	}
	if c.ShowLangCode == "" {
		c.ShowLangCode = "zh-CN"
	}
	if c.PairMgr == nil {
		c.PairMgr = &PairMgrConfig{}
	}
	if c.BTInLive == nil {
		c.BTInLive = &BtInLiveConfig{}
	}
	if c.StratPerf == nil {
		c.StratPerf = &StratPerfConfig{}
	}
	c.StratPerf.Validate()
	c.SpiderAddr = strings.ReplaceAll(c.SpiderAddr, "host.docker.internal", "127.0.0.1")
	if c.SpiderAddr == "" {
		c.SpiderAddr = "127.0.0.1:6789"
	}
	return c.NormalizeRunPolicies()
}

// NormalizeRunPolicies prepares policy fields for an explicit runtime without
// installing configuration into package-level state.
func (c *Config) NormalizeRunPolicies() *errs.Error {
	if err := validateTimeSeriesPolicies(c.RunPolicy); err != nil {
		return err
	}
	counts := make(map[string]int)
	for _, policy := range c.RunPolicy {
		if policy == nil {
			return errs.NewMsg(core.ErrBadConfig, "nil run policy")
		}
		policy.Index = counts[policy.Name]
		counts[policy.Name]++
		if policy.TimeFrames != "" && len(policy.RunTimeframes) == 0 {
			policy.RunTimeframes = SplitTimeFrames(policy.TimeFrames)
		}
		policy.Roll = strings.ToLower(strings.TrimSpace(policy.Roll))
		if policy.Roll != "" && !slices.Contains(RollPolicies, policy.Roll) {
			return errs.NewMsg(core.ErrBadConfig, "run_policy %s: roll %q is unknown, expected one of: %s", policy.Name, policy.Roll, strings.Join(RollPolicies, ", "))
		}
		if policy.Params == nil {
			policy.Params = make(map[string]float64)
		}
		policy.defs = make(map[string]*core.Param)
	}
	return nil
}
