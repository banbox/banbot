package scriptmcp

import (
	"context"

	"github.com/banbox/banbot/script"
)

type realEngine struct{}

// DefaultEngine is the production Engine backed by package script.
func DefaultEngine() Engine { return realEngine{} }

func (realEngine) Compile(name, source string, hint script.Slot) (*script.Program, error) {
	return script.Compile(name, source, hint)
}

func (realEngine) Call(ctx context.Context, p *script.Program, in script.CallInput, dryRun bool) (*script.Result, error) {
	return p.Call(ctx, in, dryRun)
}

func (realEngine) Specs() []script.SlotSpec { return script.Specs() }

func (realEngine) Confirm(op script.Operation) script.ConfirmDecision { return script.Confirm(op) }
