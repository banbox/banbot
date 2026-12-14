package config

type ArrString []string

func (i *ArrString) String() string {
	return "my string representation"
}

func (i *ArrString) Set(value string) error {
	*i = append(*i, value)
	return nil
}

// LoadOptions are the inputs of the configuration loader: which sources to merge and which explicit overrides
// the caller applies on top of them. A command line builds it from its flags; every other caller builds it
// directly. Only a field the caller set explicitly (ExplicitFlags) or a non-zero value replaces a key of the
// merged YAML.
type LoadOptions struct {
	ExplicitFlags map[string]bool // Only flags supplied by the caller override explicit zero/empty YAML values.
	Configs       ArrString
	ConfigData    string
	DataDir       string
	NoDefault     bool
	// Env decides what ${VAR} references in the loaded layers may read. The zero value rejects them
	// (env_expand_disabled); a command line sets EnvExpandAll().
	Env       EnvPolicy
	UserLevel bool // the --config files and ConfigData are user-level: literal credentials in them are reported (secret_in_user_config)
	// TimeRangeOptional lets a configuration without time_start/timerange load (no TimeRange is resolved); a
	// range that is present is still validated. For static validation of a configuration not run as a backtest.
	TimeRangeOptional bool
	TimeZone          string
	MaxPoolSize       int
	TimeRange         string
	TimeStart         string
	TimeEnd           string
	TimeFrames        []string
	Pairs             []string
	StakeAmount       float64
	StakePct          float64
	BTStrict          bool
	BTStrictSet       bool
}
