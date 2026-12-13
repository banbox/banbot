package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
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

const OrderHaltCheckpoint = "order-halt-v1"

// orderHaltRecord is the stored form of the halted state. A reset stores Halted=false with the reset time and
// operator, which keeps the last transition auditable.
type OrderHaltRecord struct {
	Halted    bool   `json:"halted"`
	SinceMS   int64  `json:"since_ms,omitempty"`
	Sent      int    `json:"sent,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	WindowMS  int64  `json:"window_ms,omitempty"`
	Reason    string `json:"reason,omitempty"`
	ResetAtMS int64  `json:"reset_at_ms,omitempty"`
	ResetBy   string `json:"reset_by,omitempty"`
}

func (r OrderHaltRecord) Halt() OrderHalt {
	return OrderHalt{Halted: r.Halted, SinceMS: r.SinceMS, Sent: r.Sent, Limit: r.Limit,
		Window: time.Duration(r.WindowMS) * time.Millisecond, Reason: r.Reason}
}

// loadOrderHalt reads the stored halted state (zero value when none was ever stored).
func (s *Store) LoadOrderHalt(ctx context.Context) (OrderHaltRecord, error) {
	var rec OrderHaltRecord
	body, err := s.StrategyCheckpoint(ctx, "account-risk", OrderHaltCheckpoint)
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

func (s *Store) SaveOrderHalt(ctx context.Context, rec OrderHaltRecord) error {
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return s.SaveStrategyCheckpoint(ctx, "account-risk", OrderHaltCheckpoint, body)
}
