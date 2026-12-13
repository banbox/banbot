package entry

import (
	"context"

	"github.com/banbox/banbot/factor/runner"
)

// FactorSinkFactory lets embedded runtime owners attach reconciled account
// execution without giving archival research an exchange/global dependency.
type FactorSinkFactory func(context.Context, runner.Config, bool) (runner.Sink, func() error, error)
