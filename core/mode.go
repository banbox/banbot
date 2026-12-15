package core

// Mode is the run mode of a Runtime. It is fixed when the State is built and
// is read without a lock on hot paths.
type Mode uint8

const (
	// ModeOther is a maintenance or tool run with no market loop.
	ModeOther Mode = iota
	// ModeLive trades against a live (or dry_run) account.
	ModeLive
	// ModeBacktest replays history on a simulated clock.
	ModeBacktest
	// ModeData downloads or maintains data.
	ModeData
)

// String returns the wire name of the mode (RunMode* constants).
func (m Mode) String() string {
	switch m {
	case ModeLive:
		return RunModeLive
	case ModeBacktest:
		return RunModeBackTest
	case ModeData:
		return RunModeData
	}
	return RunModeOther
}

// ParseMode maps a wire name to a Mode; an unknown or empty name is ModeOther.
func ParseMode(name string) Mode {
	switch name {
	case RunModeLive:
		return ModeLive
	case RunModeBackTest:
		return ModeBacktest
	case RunModeData:
		return ModeData
	}
	return ModeOther
}

// EnvKind is the run environment: dry_run (default), test or prod.
type EnvKind uint8

const (
	// EnvDryRun trades on paper.
	EnvDryRun EnvKind = iota
	// EnvTest uses the exchange test network.
	EnvTest
	// EnvProd trades real accounts.
	EnvProd
)

// String returns the wire name of the environment (RunEnv* constants).
func (e EnvKind) String() string {
	switch e {
	case EnvTest:
		return RunEnvTest
	case EnvProd:
		return RunEnvProd
	}
	return RunEnvDryRun
}

// Real reports whether the environment sends orders to a venue session: production, or the venue's own test
// environment (testnet, sandbox or demo trading). dry_run trades on paper.
func (e EnvKind) Real() bool { return e == EnvProd || e == EnvTest }

// RealEnv is EnvKind.Real for a wire name: "prod" and "test" send orders to a venue session, "dry_run" and an
// unset or unknown name do not.
func RealEnv(env string) bool { return ParseEnv(env).Real() }

// ParseEnv maps a wire name to an EnvKind; an unknown or empty name is EnvDryRun.
func ParseEnv(name string) EnvKind {
	switch name {
	case RunEnvTest:
		return EnvTest
	case RunEnvProd:
		return EnvProd
	}
	return EnvDryRun
}

// ModeBy maps a backtest/live flag pair to a Mode: backtest wins, then live, else ModeOther. It is for callers
// that still derive the mode from two booleans (parameterized tests).
func ModeBy(backtest, live bool) Mode {
	switch {
	case backtest:
		return ModeBacktest
	case live:
		return ModeLive
	}
	return ModeOther
}
