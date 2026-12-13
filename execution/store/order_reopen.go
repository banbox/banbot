package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


// OrderReopen is the audited operator command that reopens an order the account closed as Rejected after
// the venue later reported a fill for it (see RECOVERY.md). It is not a repair of the ledger: it moves the
// order from Rejected to Unknown through orderfsm (EventReopen) so that the normal recovery path (a venue
// query by the stable client ID, authoritative fill history, ApplyFill) can settle it. Nothing is sent,
// no fill is booked and no balance changes in the reopening transaction.
type OrderReopen struct {
	// ID is the identity of the command; replaying the same command is a no-op, reusing it with other content
	// fails with ErrEventReused.
	ID      string
	OrderID string
	// ClientID must equal the stored client order ID of the order (the exact venue identity).
	ClientID string
	// ExchangeID, when the operator knows it, is recorded as evidence; it must not contradict a stored one.
	ExchangeID string `json:",omitempty"`
	// By names the operator, Reason says why the rejection is believed wrong and Evidence points at the venue
	// proof (trade IDs, ticket). All three are required: the command is a recorded decision.
	By       string
	Reason   string
	Evidence string
	AtMS     int64
}


// orderReopenEventKind is the exec_event kind of the audit record.
const OrderReopenEventKind = "OrderReopen"


// orderReopenRecord is the event body: the command plus the facts it overrode.
type orderReopenRecord struct {
	Command         OrderReopen
	PreviousState   ledger.RealOrderState
	PreviousAttempt int64
	Account         ledger.AccountKey
}


func (c OrderReopen) Validate() error {
	if !ledger.CanonicalID(c.ID) || len(c.ID) > 512 || !ledger.CanonicalID(c.OrderID) || !ledger.CanonicalID(c.ClientID) || c.AtMS < 0 {
		return errors.New("execution: invalid order reopen identity")
	}
	for _, text := range []string{c.By, c.Reason, c.Evidence} {
		if strings.TrimSpace(text) == "" {
			return errors.New("execution: order reopen needs the operator, the reason and the venue evidence")
		}
	}
	return nil
}


// ReopenRejectedOrder reopens one Rejected order as Unknown and appends the audit record, in one
// transaction. It validates that the order exists with exactly the named client identity, is Rejected and
// has no fill. It returns false for a replay of an already recorded command.
func (s *Store) ReopenRejectedOrder(ctx context.Context, cmd OrderReopen) (bool, error) {
	if err := cmd.Validate(); err != nil {
		return false, err
	}
	reopened := false
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		// A replay is judged by the command alone: the facts it overrode have changed since.
		if kind, old, err := tx.Repo.Event(cmd.ID); err == nil {
			var prior orderReopenRecord
			if kind != OrderReopenEventKind || json.Unmarshal([]byte(old), &prior) != nil || prior.Command != cmd {
				return ledger.ErrEventReused
			}
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		order, err := s.ReadOrder(ctx, tx, cmd.OrderID)
		if err != nil {
			return err
		}
		if order.ClientID != cmd.ClientID || cmd.ExchangeID != "" && order.ExchangeID != "" && order.ExchangeID != cmd.ExchangeID {
			return errors.New("execution: order reopen names a different order identity")
		}
		record := orderReopenRecord{Command: cmd, PreviousState: order.State, PreviousAttempt: order.Attempt, Account: s.Key}
		body, err := ledger.Payload(record)
		if err != nil {
			return err
		}
		fresh, err := s.RecordEvent(tx, cmd.ID, OrderReopenEventKind, body)
		if err != nil || !fresh {
			return err
		}
		if order.FilledSteps != 0 {
			return errors.New("execution: a rejected order with fills cannot be reopened")
		}
		if _, err := s.MoveOrder(tx, cmd.OrderID, order.State, ledger.EventReopen, ledger.OrderFacts{}); err != nil {
			return err
		}
		if err := s.RecordAttemptResult(tx, cmd.OrderID, -1, "Reopened:"+cmd.By); err != nil {
			return err
		}
		if err := s.CommitAccountEvent(tx, cmd.ID, dnum.Zero, nil); err != nil {
			return err
		}
		reopened = true
		return nil
	})
	return reopened, err
}
