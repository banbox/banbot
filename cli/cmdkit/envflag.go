package cmdkit

import (
	"github.com/banbox/banbot/config"
	"github.com/spf13/pflag"
)

// EnvFlag is the --no-env-expand switch of a command that loads configuration. It is the one place that binds the
// flag and turns it into a config.EnvPolicy: Common and ConfigSourceFlags embed it, a command with flags of its own
// embeds it too, and TestEveryConfigCommandOffersNoEnvExpand fails for a command that loads configuration without it.
type EnvFlag struct {
	NoEnvExpand bool
}

// Bind registers --no-env-expand.
func (f *EnvFlag) Bind(fs *pflag.FlagSet) {
	fs.BoolVar(&f.NoEnvExpand, config.NoEnvExpandFlag, false, config.NoEnvExpandUsage)
}

// Env is the ${VAR} policy of the command: every reference reads the process environment unless --no-env-expand is
// given.
func (f EnvFlag) Env() config.EnvPolicy { return config.EnvForCommand(f.NoEnvExpand) }
