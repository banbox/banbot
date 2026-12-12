package execution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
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
const orderReopenEventKind = "OrderReopen"

// orderReopenRecord is the event body: the command plus the facts it overrode.
type orderReopenRecord struct {
	Command         OrderReopen
	PreviousState   RealOrderState
	PreviousAttempt int64
	Account         AccountKey
}

func (c OrderReopen) validate() error {
	if !canonicalID(c.ID) || len(c.ID) > 512 || !canonicalID(c.OrderID) || !canonicalID(c.ClientID) || c.AtMS < 0 {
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
	if err := cmd.validate(); err != nil {
		return false, err
	}
	reopened := false
	err := s.commit(ctx, func(tx *storeTxn) error {
		// A replay is judged by the command alone: the facts it overrode have changed since.
		if kind, old, err := tx.repo.Event(cmd.ID); err == nil {
			var prior orderReopenRecord
			if kind != orderReopenEventKind || json.Unmarshal([]byte(old), &prior) != nil || prior.Command != cmd {
				return ErrEventReused
			}
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		order, err := s.readOrder(ctx, tx, cmd.OrderID)
		if err != nil {
			return err
		}
		if order.ClientID != cmd.ClientID || cmd.ExchangeID != "" && order.ExchangeID != "" && order.ExchangeID != cmd.ExchangeID {
			return errors.New("execution: order reopen names a different order identity")
		}
		record := orderReopenRecord{Command: cmd, PreviousState: order.State, PreviousAttempt: order.Attempt, Account: s.key}
		body, err := payload(record)
		if err != nil {
			return err
		}
		fresh, err := s.recordEvent(tx, cmd.ID, orderReopenEventKind, body)
		if err != nil || !fresh {
			return err
		}
		if order.FilledSteps != 0 {
			return errors.New("execution: a rejected order with fills cannot be reopened")
		}
		if _, err := s.moveOrder(tx, cmd.OrderID, order.State, EventReopen, OrderFacts{}); err != nil {
			return err
		}
		if err := s.recordAttemptResult(tx, cmd.OrderID, -1, "Reopened:"+cmd.By); err != nil {
			return err
		}
		if err := s.commitAccountEvent(tx, cmd.ID, dnum.Zero, nil); err != nil {
			return err
		}
		reopened = true
		return nil
	})
	return reopened, err
}

// ReopenRejectedOrder runs the reopen as owner work: the sender token is checked and the call is serialized
// with the account's other local writes. Reconciling the reopened order (OwnerExecutor.Recover, the private
// report worker) is a separate, explicit step.
func (e *OwnerExecutor) ReopenRejectedOrder(cmd OrderReopen) (bool, error) {
	var reopened bool
	err := e.local(func(ctx context.Context) error {
		var err error
		reopened, err = e.Store.ReopenRejectedOrder(ctx, cmd)
		return err
	})
	return reopened, err
}

// ReopenRejectedOrder is the account's operator command (Hub route order-reopen).
func (s *SharedAccount) ReopenRejectedOrder(ctx context.Context, cmd OrderReopen) (bool, error) {
	reopened, err := s.executorFor(ctx).ReopenRejectedOrder(cmd)
	if reopened {
		log.Warn("execution: a rejected order was reopened", zap.String("account", s.owner.Token().Key.Account), zap.String("order", cmd.OrderID), zap.String("by", cmd.By), zap.String("evidence", cmd.Evidence))
	}
	return reopened, err
}

// ReopenRejectedOrder reopens a rejected order of a registered account (see SharedAccount.ReopenRejectedOrder).
func (h *Hub) ReopenRejectedOrder(ctx context.Context, key AccountKey, cmd OrderReopen) (bool, error) {
	var reopened bool
	err := h.use(ctx, key, func(account *SharedAccountBorrow) error {
		var err error
		reopened, err = account.Service().ReopenRejectedOrder(ctx, cmd)
		return err
	})
	return reopened, err
}
