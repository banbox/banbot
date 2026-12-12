package execution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Persistence of the order-rate halt (submit_policy.go). A tripped guard stops the account from sending until an
// operator resets it; the state is written to the account store in the same call that refuses the tripping
// order, so a restart (crash, deploy, supervisor restart loop) comes back halted instead of sending again. The
// reset is the only way out: SharedAccount.ResetOrderHalt (web POST /api/bot/order_halt, Hub RPC reset-order-halt).
//
// Not persisted, by decision: the sliding send window and the throttle backoff. The window only counts the sends
// of the last Window (a minute by default); the halted state, which is what stops a runaway loop, is stored, and
// a halted guard admits nothing. The backoff is a bounded wait (ThrottleTotal, 10 s by default) inside ONE submit
// call: the venue created nothing for a throttled answer, so after a restart the order is either still Prepared
// (it is sent again with a fresh budget and the venue answers its own limit again) or Sending/Unknown (never
// resent, reconciled by client order id), and no wait needs to survive. The memory store keeps the halt for the
// lifetime of the process only, like everything else it holds.

const orderHaltCheckpoint = "order-halt-v1"

// orderHaltRecord is the stored form of the halted state. A reset stores Halted=false with the reset time and
// operator, which keeps the last transition auditable.
type orderHaltRecord struct {
	Halted    bool   `json:"halted"`
	SinceMS   int64  `json:"since_ms,omitempty"`
	Sent      int    `json:"sent,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	WindowMS  int64  `json:"window_ms,omitempty"`
	Reason    string `json:"reason,omitempty"`
	ResetAtMS int64  `json:"reset_at_ms,omitempty"`
	ResetBy   string `json:"reset_by,omitempty"`
}

func (r orderHaltRecord) halt() OrderHalt {
	return OrderHalt{Halted: r.Halted, SinceMS: r.SinceMS, Sent: r.Sent, Limit: r.Limit,
		Window: time.Duration(r.WindowMS) * time.Millisecond, Reason: r.Reason}
}

// loadOrderHalt reads the stored halted state (zero value when none was ever stored).
func (s *Store) loadOrderHalt(ctx context.Context) (orderHaltRecord, error) {
	var rec orderHaltRecord
	body, err := s.StrategyCheckpoint(ctx, "account-risk", orderHaltCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return rec, nil
	}
	if err != nil {
		return rec, err
	}
	if err = json.Unmarshal(body, &rec); err != nil {
		return rec, err
	}
	return rec, nil
}

func (s *Store) saveOrderHalt(ctx context.Context, rec orderHaltRecord) error {
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return s.SaveStrategyCheckpoint(ctx, "account-risk", orderHaltCheckpoint, body)
}

// bindOrderHalt connects the account's guard to its store: the stored halt is restored (an unreadable record
// fails the start: an account that cannot tell whether it was halted must not send), and a trip is stored before
// the tripping order is refused.
func (s *SharedAccount) bindOrderHalt() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec, err := s.store.loadOrderHalt(ctx)
	if err != nil {
		return err
	}
	if rec.Halted {
		s.guard.restore(rec.halt())
		log.Error("execution: the account was halted by the order-rate guard before the restart and stays halted until it is reset",
			zap.String("account", s.owner.Token().Key.Account), zap.String("state", rec.halt().String()))
	}
	s.guard.OnTrip = func(h OrderHalt) {
		log.Error("execution: the order-rate guard tripped: the account stops sending orders until it is reset",
			zap.String("account", s.owner.Token().Key.Account), zap.String("state", h.String()))
		s.haltMu.Lock()
		defer s.haltMu.Unlock()
		if !s.guard.State().Halted {
			return // reset between the trip and this write
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.store.saveOrderHalt(ctx, orderHaltRecord{Halted: true, SinceMS: h.SinceMS, Sent: h.Sent, Limit: h.Limit,
			WindowMS: h.Window.Milliseconds(), Reason: h.Reason}); err != nil {
			log.Error("execution: the order halt could not be stored: a restart would send again", zap.String("account", s.owner.Token().Key.Account), zap.Error(err))
		}
	}
	return nil
}

// ResetOrderHalt clears a tripped order-rate guard (an operator action after the cause was fixed) and stores the
// cleared state with the time and the operator. The stored state is cleared first: a failed write keeps the account
// halted and returns the error. Resetting an account that is not halted is a no-op.
func (s *SharedAccount) ResetOrderHalt(ctx context.Context, by string) error {
	s.haltMu.Lock()
	defer s.haltMu.Unlock()
	if !s.guard.State().Halted {
		return nil
	}
	if err := s.store.saveOrderHalt(ctx, orderHaltRecord{ResetAtMS: time.Now().UnixMilli(), ResetBy: by}); err != nil {
		return err
	}
	s.guard.Reset()
	log.Warn("execution: the order halt was reset", zap.String("account", s.owner.Token().Key.Account), zap.String("by", by))
	return nil
}

// OrderHaltStatus is the halted state of an account's order-rate guard (the Hub calls it for its accounts).
func (h *Hub) OrderHaltStatus(ctx context.Context, key AccountKey) (OrderHalt, error) {
	var halt OrderHalt
	err := h.use(ctx, key, func(account *SharedAccountBorrow) error {
		halt = account.Service().OrderHalt()
		return nil
	})
	return halt, err
}

// ResetOrderHalt resets the order halt of a registered account (see SharedAccount.ResetOrderHalt).
func (h *Hub) ResetOrderHalt(ctx context.Context, key AccountKey, by string) error {
	return h.use(ctx, key, func(account *SharedAccountBorrow) error {
		return account.Service().ResetOrderHalt(ctx, by)
	})
}
