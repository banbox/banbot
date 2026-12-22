package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
)

// ErrContractSizeUnits refuses a store whose money amounts were booked with a contract size that base-unit
// quantities do not carry: its quantity steps are right, but every cost, cash and fee of them is that factor off.
var ErrContractSizeUnits = errors.New("execution: store holds positions booked with the venue contract size on top of base-unit quantities; flatten the account and remove the store")

// CheckUnitMultipliers refuses (ErrContractSizeUnits) a store opened for instruments of another unit convention.
// Hosts call it after opening a durable store. It looks for stored positions (a row stays for every instrument that ever traded) and
// active orders of a crypto linear instrument valued with a contract size other than the 1 its descriptor has now.
func (s *Store) CheckUnitMultipliers(ctx context.Context, instruments []ledger.Instrument) error {
	one := dnum.NewFromInt(1)
	units := make(map[string]bool)
	for _, inst := range instruments {
		if inst.Rules == nil || inst.IsInverse() || !inst.ContractSize.Equal(one) {
			continue
		}
		if asset := inst.Rules.Spec().Asset; asset == "" || asset == banexg.AssetCrypto {
			units[inst.ID] = true
		}
	}
	if len(units) == 0 {
		return nil
	}
	check := func(i ledger.Instrument) error {
		if units[i.ID] && !i.ContractSize.Equal(one) {
			return fmt.Errorf("%w (instrument %s, stored contract size %s)", ErrContractSizeUnits, i.ID, i.ContractSize)
		}
		return nil
	}
	return s.ReadRecord(ctx, func(tx *StoreTxn) error {
		for _, read := range []func() ([]string, error){tx.Repo.ActualPositions, tx.Repo.ExternalPositions} {
			bodies, err := read()
			if err != nil {
				return err
			}
			for _, body := range bodies {
				var stored struct{ Instrument ledger.Instrument }
				if err := json.Unmarshal([]byte(body), &stored); err != nil {
					return err
				}
				if err := check(stored.Instrument); err != nil {
					return err
				}
			}
		}
		// an order in flight has no position yet
		ids, err := tx.Repo.ActiveOrderIDs()
		if err != nil {
			return err
		}
		for _, id := range ids {
			order, err := s.ReadOrder(ctx, tx, id)
			if err != nil {
				return err
			}
			if err := check(order.Intent.Instrument); err != nil {
				return err
			}
		}
		return nil
	})
}
