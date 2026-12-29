package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banexg"
)

// ErrContractSizeUnits refuses a store written with a contract size that base-unit quantities do not carry. Of
// its booked orders the quantity steps are right but every cost, cash and fee is that factor off; of its targets
// and pending entries not sent yet the steps themselves were sized that factor off.
var ErrContractSizeUnits = startfail.Sentinel("old_contract_units", "execution: the account store was written with the venue contract size applied on top of base-unit quantities; cancel the open orders and close the positions at the venue, then remove the store (a Hub account: its whole directory under <data dir>/execution) and restart")

// baseUnits reports a rule-bound crypto linear instrument, whose quantity unit is one base asset.
func baseUnits(inst ledger.Instrument) bool {
	if inst.Rules == nil || inst.IsInverse() || !inst.ContractSize.Equal(dnum.NewFromInt(1)) {
		return false
	}
	asset := inst.Rules.Spec().Asset
	return asset == "" || asset == banexg.AssetCrypto
}

// OldContractUnits reports that written, a descriptor of the instrument current describes now, carries the venue
// contract size on top of base-unit quantities.
func OldContractUnits(current, written ledger.Instrument) bool {
	return baseUnits(current) && !written.ContractSize.Equal(current.ContractSize)
}

// CheckUnitMultipliers refuses (ErrContractSizeUnits) a store opened for instruments of another unit convention.
// Hosts call it after opening a durable store and before an instrument gets a quote. It looks for a crypto linear
// instrument stored with a contract size other than the 1 its descriptor has now in: the positions (a row stays for
// every instrument that ever traded), the active orders, the latest plan's targets (kept after a refused or
// canceled order, and merged by ID into the next rebalance: they would be sent that factor off) and the pending book.
func (s *Store) CheckUnitMultipliers(ctx context.Context, instruments []ledger.Instrument) error {
	units := make(map[string]ledger.Instrument)
	for _, inst := range instruments {
		if baseUnits(inst) {
			units[inst.ID] = inst
		}
	}
	if len(units) == 0 {
		return nil
	}
	check := func(i ledger.Instrument) error {
		if current, ok := units[i.ID]; ok && OldContractUnits(current, i) {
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
		if err := checkPlanUnits(tx, check); err != nil {
			return err
		}
		if err := checkPendingUnits(tx, check); err != nil {
			return err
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

// checkPlanUnits checks the descriptors of the instruments the latest plan still targets.
func checkPlanUnits(tx *StoreTxn, check func(ledger.Instrument) error) error {
	body, err := tx.Repo.LatestPlan()
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var plan ledger.Plan
	if err := json.Unmarshal([]byte(body), &plan); err != nil {
		return err
	}
	targeted := make(map[string]bool, len(plan.Targets))
	for _, target := range plan.Targets {
		targeted[target.Instrument] = targeted[target.Instrument] || target.SignedSteps != 0
	}
	for _, instrument := range plan.Instruments {
		if targeted[instrument.ID] {
			if err := check(instrument); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkPendingUnits(tx *StoreTxn, check func(ledger.Instrument) error) error {
	body, err := tx.Repo.StrategyCheckpoint(PendingBookStrategy, PendingBookName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var definitions []ledger.PendingDefinition
	if err := json.Unmarshal([]byte(body), &definitions); err != nil {
		return err
	}
	for _, definition := range definitions {
		if err := check(definition.Instrument); err != nil {
			return err
		}
	}
	return nil
}
