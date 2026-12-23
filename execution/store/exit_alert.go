package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

const (
	exitAlertCheckpoint = "exit-alerts-v1"
	exitAlertKeep       = 20
)

// ExitAlert records an exit order (stop-loss, take-profit or exit limit) that the venue cancelled or refused while
// the position stayed open. It is kept with the account, so a robot of a Hub account, whose owner process has no
// notification channel, can report it and the dashboard can show it.
type ExitAlert struct {
	AtMS       int64             `json:"at_ms"`
	Strategy   ledger.StrategyID `json:"strategy"`
	Instrument string            `json:"instrument"`
	OrderID    string            `json:"order_id"`
	Code       string            `json:"code"` // venue_canceled or the venue's refusal code
	// Retried: the protection is sent again after a pause.
	Retried bool `json:"retried,omitempty"`
}

// NoteExitAlerts appends alerts, keeping the newest exitAlertKeep.
func (s *Store) NoteExitAlerts(ctx context.Context, alerts []ExitAlert) error {
	if len(alerts) == 0 {
		return nil
	}
	return s.Atomically(ctx, func(ctx context.Context) error {
		kept, err := s.LoadExitAlerts(ctx)
		if err != nil {
			return err
		}
		kept = append(kept, alerts...)
		body, err := json.Marshal(kept[max(0, len(kept)-exitAlertKeep):])
		if err != nil {
			return err
		}
		return s.SaveStrategyCheckpoint(ctx, "account-risk", exitAlertCheckpoint, body)
	})
}

// LoadExitAlerts reads the stored alerts, oldest first.
func (s *Store) LoadExitAlerts(ctx context.Context) ([]ExitAlert, error) {
	body, err := s.StrategyCheckpoint(ctx, "account-risk", exitAlertCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var alerts []ExitAlert
	err = json.Unmarshal(body, &alerts)
	return alerts, err
}
