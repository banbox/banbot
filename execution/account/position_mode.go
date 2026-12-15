package account

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

var (
	// ErrPositionModeBusy: the account's ledger holds an open position or a working order, so its exchange
	// position mode cannot change (the venue refuses the switch, and an order sent in the old shape would be
	// refused after it).
	ErrPositionModeBusy = errors.New("execution: position mode cannot change while the account has open positions or working orders")
	// ErrPositionModeUnsupported: the account's adapter has no exchange position mode to read or switch (a
	// simulated dry_run account, a venue without the capability).
	ErrPositionModeUnsupported = errors.New("execution: the account's adapter cannot read or switch the exchange position mode")
)

// PositionModeController is implemented by the venue adapter of a real account: it reads and switches the
// position mode (banexg.PosModeHedge / PosModeOneWay) of the exchange account through the adapter's own
// transport.
type PositionModeController interface {
	PositionMode(ctx context.Context) (string, error)
	SetPositionMode(ctx context.Context, mode string) error
}

// PositionModeSwitch is the outcome of SwitchPositionMode.
type PositionModeSwitch struct {
	// Before and After are the exchange account's modes before the call and read back after it.
	Before, After string
	Changed       bool
}

func (s *SharedAccount) positionModeController() (PositionModeController, bool) {
	controller, ok := s.Opts.Adapter.(PositionModeController)
	return controller, ok
}

// PositionMode reads the exchange account's position mode through the account's adapter.
func (b *SharedAccountBorrow) PositionMode(ctx context.Context) (string, error) {
	var mode string
	err := b.Use(func(s *SharedAccount) error {
		controller, ok := s.positionModeController()
		if !ok {
			return ErrPositionModeUnsupported
		}
		return s.Owner.DoLocal(s.Owner.Token(), func(context.Context) error {
			var err error
			mode, err = controller.PositionMode(ctx)
			return err
		})
	})
	return mode, err
}

// SwitchPositionMode puts the exchange account into mode through the account's single writer: the switch runs
// inside the owner's serialized work (no order of the account is sent meanwhile), refuses with ErrPositionModeBusy
// while the ledger holds a position (own, external, either side) or a working order, calls the adapter, and
// reads the mode back. Switching to the mode the account is in changes nothing. It never runs on its own: a
// caller (the Dashboard action) asks for it explicitly.
func (b *SharedAccountBorrow) SwitchPositionMode(ctx context.Context, mode string) (PositionModeSwitch, error) {
	var res PositionModeSwitch
	err := b.Use(func(s *SharedAccount) error {
		controller, ok := s.positionModeController()
		if !ok {
			return ErrPositionModeUnsupported
		}
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			snapshot, err := s.AccountStore.Snapshot(ownerCtx)
			if err != nil {
				return err
			}
			if busyAccount(snapshot) {
				return ErrPositionModeBusy
			}
			if res.Before, err = controller.PositionMode(ctx); err != nil {
				return err
			}
			res.After = res.Before
			if res.Before == mode {
				return nil
			}
			if err = controller.SetPositionMode(ctx, mode); err != nil {
				return err
			}
			res.Changed = true
			// the venue's answer is what counts, not the request
			res.After, err = controller.PositionMode(ctx)
			return err
		})
	})
	return res, err
}

// busyAccount reports an open position on any side or a working order in the snapshot.
func busyAccount(snapshot ledger.AccountSnapshot) bool {
	for _, group := range [][]ledger.VirtualLot{snapshot.Lots, snapshot.ActualPositions, snapshot.ExternalPositions} {
		for _, lot := range group {
			if lot.Open() {
				return true
			}
		}
	}
	for _, order := range snapshot.Orders {
		if !order.State.Terminal() {
			return true
		}
	}
	return false
}
