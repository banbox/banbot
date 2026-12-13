package opt

import (
	"context"
	"errors"

	"github.com/banbox/banbot/internal/registry"
	"go.uber.org/zap"
)

// PairPicker selects the pairs of one result under ctx, the cancellation context of the result's runtime.
type PairPicker func(ctx context.Context, r *BTResult) []string

var pairPickers = registry.New[string, PairPicker]("opt.pairpicker")

// RegisterPairPicker adds a named picker; a duplicate or empty name, or a nil picker, is an error.
func RegisterPairPicker(name string, picker PairPicker) error {
	if name == "" || picker == nil {
		return errors.New("pair picker name and function are required")
	}
	return pairPickers.Register(name, picker)
}

// MustRegisterPairPicker is RegisterPairPicker for init-time registration; it panics on error.
func MustRegisterPairPicker(name string, picker PairPicker) {
	if err := RegisterPairPicker(name, picker); err != nil {
		panic(err)
	}
}

func GetPairPicker(name string) (PairPicker, bool) { return pairPickers.Lookup(name) }

// UnregisterPairPicker removes a picker (used by script pickers that are replaced on reload).
func UnregisterPairPicker(name string) { _ = pairPickers.Unregister(name) }

func SnapshotPairPickers() map[string]PairPicker { return pairPickers.Snapshot() }

func selectPairs(r *BTResult, name string) []string {
	fn, ok := GetPairPicker(name)
	if !ok {
		r.logger().Warn("PairPickers not found", zap.String("name", name))
		return nil
	}
	return fn(r.context(), r)
}
