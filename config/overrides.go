package config

import (
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
)

// The command line overrides the merged YAML: only a flag the caller set explicitly (ExplicitFlags) or a
// non-zero value replaces a key, and every override is recorded with a "cli" origin.

func (a *LoadOptions) hasTimeRange() bool {
	return a.TimeRange != "" || a.ExplicitFlags["timerange"]
}

func (a *LoadOptions) hasTimeStart() bool {
	return a.TimeStart != "" || a.ExplicitFlags["timestart"]
}

// Apply merges the command-line overrides into c and resolves its time range.
func (c *Config) Apply(args *LoadOptions) error {
	c.applyArguments(args)
	return c.applyTimeRange(args)
}

func applyUnifiedArguments(cfg *Config, args *LoadOptions) error {
	cfg.applyArguments(args)
	requiresRange := cfg.TimeStart != "" || cfg.TimeRangeRaw != "" || args.hasTimeRange() || args.hasTimeStart()
	for _, policy := range cfg.Policies {
		requiresRange = requiresRange || policy.IsEngine(EngineTimeSeries)
	}
	// Archive-only research uses chunk bounds and needs no TS time range.
	if requiresRange || len(cfg.Policies) == 0 {
		return cfg.applyTimeRange(args)
	}
	return nil
}

func (c *Config) applyTimeRange(args *LoadOptions) error {
	displayLocation, err := c.ResolveDisplayLocation(args.TimeZone)
	if err != nil {
		return err
	}
	location := time.UTC
	if args.hasTimeRange() || args.hasTimeStart() {
		location = displayLocation
	}
	var start, stop = int64(0), int64(0)
	if c.TimeStart != "" {
		start, err = btime.ParseTimeMSInLocation(c.TimeStart, location)
		if err != nil {
			return NewIssue(CodeTimeInvalid, "time_start", "time_start: %s", err.Error())
		}
		if c.TimeEnd != "" {
			stop, err = btime.ParseTimeMSInLocation(c.TimeEnd, location)
			if err != nil {
				return NewIssue(CodeTimeInvalid, "time_end", "time_end: %s", err.Error())
			}
		} else {
			stop = btime.UTCStamp()
		}
	} else if strings.TrimSpace(c.TimeRangeRaw) != "" {
		start, stop, err = parseTimeRange(c.TimeRangeRaw, location)
		if err != nil {
			return NewIssue(CodeTimeInvalid, "timerange", "timerange: %s", err.Error())
		}
	} else if args.TimeRangeOptional {
		return nil
	} else {
		return NewIssue(CodeTimeRangeRequired, "time_start", "`time_start` in yml is required")
	}
	c.TimeRange = &TimeTuple{start, stop}
	if c.HistoricalCoverage != nil {
		return c.HistoricalCoverage.Normalize(c.TimeRange)
	}
	return nil
}

func (c *Config) applyArguments(args *LoadOptions) {
	if args.BTStrictSet || args.ExplicitFlags["bt-strict"] {
		c.BTStrict = args.BTStrict
	}
	if args.hasTimeRange() {
		c.TimeRangeRaw = args.TimeRange
		c.TimeStart = ""
		c.TimeEnd = ""
	}
	if args.hasTimeStart() {
		c.TimeStart = args.TimeStart
		c.TimeEnd = args.TimeEnd
		c.TimeRangeRaw = ""
	}
	if args.MaxPoolSize > 0 {
		if c.Database == nil {
			c.Database = &DatabaseConfig{}
		}
		c.Database.MaxPoolSize = args.MaxPoolSize
	}
	if args.StakeAmount > 0 || args.ExplicitFlags["stake-amount"] {
		c.StakeAmount = args.StakeAmount
	}
	if args.StakePct > 0 || args.ExplicitFlags["stake-pct"] {
		c.StakePct = args.StakePct
	}
	// Parse TimeFrames field and populate RunTimeframes
	if c.TimeFrames != "" && len(c.RunTimeframes) == 0 {
		c.RunTimeframes = SplitTimeFrames(c.TimeFrames)
	}
	if len(args.TimeFrames) > 0 || args.ExplicitFlags["timeframes"] {
		c.RunTimeframes = args.TimeFrames
	}
	if len(args.Pairs) > 0 || args.ExplicitFlags["pairs"] {
		c.Pairs = args.Pairs
	}
}

func applyCLIOrigins(fields map[string]any, origins map[string]FieldOrigin, cfg *Config, args *LoadOptions) {
	set := func(field string, value any) {
		fields[field] = cloneConfigValue(value)
		origins[field] = FieldOrigin{Source: "CLI", Kind: "cli"}
	}
	if args.BTStrictSet || args.ExplicitFlags["bt-strict"] {
		set("bt_strict", cfg.BTStrict)
	}
	if strings.TrimSpace(args.TimeZone) != "" {
		set("display_timezone", strings.TrimSpace(args.TimeZone))
	}
	if args.StakeAmount > 0 || args.ExplicitFlags["stake-amount"] {
		set("stake_amount", cfg.StakeAmount)
	}
	if args.StakePct > 0 || args.ExplicitFlags["stake-pct"] {
		set("stake_pct", cfg.StakePct)
	}
	if len(args.Pairs) > 0 || args.ExplicitFlags["pairs"] {
		set("pairs", cfg.Pairs)
	}
	if len(args.TimeFrames) > 0 || args.ExplicitFlags["timeframes"] {
		set("run_timeframes", cfg.RunTimeframes)
	}
	if args.hasTimeRange() {
		set("timerange", cfg.TimeRangeRaw)
		delete(fields, "time_start")
		delete(fields, "time_end")
		delete(origins, "time_start")
		delete(origins, "time_end")
	}
	if args.hasTimeStart() {
		set("time_start", cfg.TimeStart)
		set("time_end", cfg.TimeEnd)
		delete(fields, "timerange")
		delete(origins, "timerange")
	}
}
