package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// The account entry gate. New entries of an account are refused while ANY reason holds; exits, stop-loss /
// take-profit, reduce-only orders and every other protection never consult it. The reasons are:
//
//	operator             an operator closed the gate (EntryGateRecord, stored here, lifted only by an operator)
//	loss_stop            the loss circuit breaker paused entries (LossStopStatus, time limited)
//	maintenance_margin   a paper account fell below the maintenance margin of its positions (LossStopStatus, 10 min)
//	order_rate_halt      the order-rate guard tripped (OrderHalt: nothing is sent, entries included)
//	lease_expired        the placement lease of a live bot is not valid (internal/botlease)
//
// Only the operator reason has a record of its own; the others are read from the state that owns them, so a
// restart restores every reason without a second copy. SharedAccount.EntryGateStatus merges them; the owner
// refuses a new entry with RejectEntriesClosed while the merged gate is closed.

// EntryGateCheckpoint is the checkpoint name of the operator closure.
const EntryGateCheckpoint = "entry-gate-v1"

// Entry-gate reasons (EntryGateReason.Code).
const (
	GateOperator          = "operator"
	GateLossStop          = "loss_stop"
	GateMaintenanceMargin = "maintenance_margin"
	GateOrderRateHalt     = "order_rate_halt"
	GateLeaseExpired      = "lease_expired"
)

// EntryGateRecord is the stored operator closure. Opening stores Closed=false with the time and operator, which
// keeps the last transition auditable.
type EntryGateRecord struct {
	Closed bool   `json:"closed"`
	By     string `json:"by,omitempty"`
	AtMS   int64  `json:"at_ms,omitempty"`
	Note   string `json:"note,omitempty"`
}

// EntryGateReason is one reason the gate is closed. UntilMS is 0 for a reason that lasts until it is lifted.
type EntryGateReason struct {
	Code    string `json:"code"`
	SinceMS int64  `json:"since_ms,omitempty"`
	UntilMS int64  `json:"until_ms,omitempty"`
	By      string `json:"by,omitempty"`
	Note    string `json:"note,omitempty"`
}

// EntryGateStatus is the merged gate of an account: Open is true when no reason holds.
type EntryGateStatus struct {
	Open    bool              `json:"allow_open"`
	Reasons []EntryGateReason `json:"reasons"`
}

// Codes lists the reason codes of a closed gate.
func (s EntryGateStatus) Codes() []string {
	codes := make([]string, len(s.Reasons))
	for i, r := range s.Reasons {
		codes[i] = r.Code
	}
	return codes
}

// LoadEntryGate reads the stored operator closure (zero value when none was ever stored).
func (s *Store) LoadEntryGate(ctx context.Context) (EntryGateRecord, error) {
	var rec EntryGateRecord
	body, err := s.StrategyCheckpoint(ctx, "account-risk", EntryGateCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return rec, nil
	}
	if err != nil {
		return rec, err
	}
	err = json.Unmarshal(body, &rec)
	return rec, err
}

// SaveEntryGate stores the operator closure.
func (s *Store) SaveEntryGate(ctx context.Context, rec EntryGateRecord) error {
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return s.SaveStrategyCheckpoint(ctx, "account-risk", EntryGateCheckpoint, body)
}

// MergeEntryGate merges the owners of the gate reasons into one status at now. The loss-stop state closes the
// gate while now < PausedUntilMS, with the reason it recorded (loss_stop when it recorded none).
func MergeEntryGate(operator EntryGateRecord, pause LossStopStatus, halt OrderHalt, now int64) EntryGateStatus {
	status := EntryGateStatus{Reasons: []EntryGateReason{}}
	if operator.Closed {
		status.Reasons = append(status.Reasons, EntryGateReason{Code: GateOperator, SinceMS: operator.AtMS, By: operator.By, Note: operator.Note})
	}
	if pause.PausedUntilMS > now {
		code := pause.Reason
		if code == "" {
			code = GateLossStop
		}
		status.Reasons = append(status.Reasons, EntryGateReason{Code: code, SinceMS: pause.TrippedAtMS, UntilMS: pause.PausedUntilMS})
	}
	if halt.Halted {
		status.Reasons = append(status.Reasons, EntryGateReason{Code: GateOrderRateHalt, SinceMS: halt.SinceMS})
	}
	status.Open = len(status.Reasons) == 0
	return status
}
