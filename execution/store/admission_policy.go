package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// AdmissionPolicy is the account-level time-series entry admission limit set,
// enforced by the account owner when a create command is accepted. It
// mirrors the robot-side max_open_orders / max_simul_open: the robot keeps
// its local check as an early filter, the owner is the authority across every
// robot sharing the account. Zero means unlimited.
//
//   - MaxOpenOrders bounds the account's open time-series lots (held, or with
//     an active unfilled entry), over all strategies and robots.
//   - MaxSimulOpen bounds the new entries accepted in one bar round. The owner
//     does not know bars: a round is the request's timeframe window aligned
//     from TimeSeriesMetadata.CreatedMS (the robot clock the robot aligns its
//     own round with). The newest round seen is kept; a request from an older
//     round counts in it, so a lagging robot can never reopen a spent round.
//     A request without a timeframe window ("ws") is not round-limited.
//
// Only lots and creates carrying TimeSeriesMetadata are counted; rebalance /
// factor lots are outside max_open_orders, as on the robot side.
type AdmissionPolicy struct {
	MaxOpenOrders int
	MaxSimulOpen  int
}

func (p AdmissionPolicy) Enabled() bool { return p.MaxOpenOrders > 0 || p.MaxSimulOpen > 0 }

func (p AdmissionPolicy) Validate() error {
	const limit = 1_000_000
	if p.MaxOpenOrders < 0 || p.MaxOpenOrders > limit || p.MaxSimulOpen < 0 || p.MaxSimulOpen > limit {
		return errors.New("execution: invalid admission policy")
	}
	return nil
}

func minLimit(a, b int) int {
	if a <= 0 {
		return b
	}
	if b <= 0 {
		return a
	}
	return min(a, b)
}

// AdmissionStatus is the durable admission state of one account.
//
// Each robot registers its own configured limits under a stable registrant
// identity. The effective policy is the most restrictive non-zero value of
// every registrant per field, so two robots with different limits can never
// widen each other's account limit. A registrant replaces only its own entry
// (a changed config takes effect on its restart); an empty policy removes it.
// A retired robot keeps constraining the account until it deregisters.
type AdmissionStatus struct {
	Policy        AdmissionPolicy
	Registrants   map[string]AdmissionPolicy
	WindowStartMS int64
	WindowEntries int
}

const AdmissionCheckpoint = "admission-v1"

func (st *AdmissionStatus) Recompute() {
	st.Policy = AdmissionPolicy{}
	for _, p := range st.Registrants {
		st.Policy.MaxOpenOrders = minLimit(st.Policy.MaxOpenOrders, p.MaxOpenOrders)
		st.Policy.MaxSimulOpen = minLimit(st.Policy.MaxSimulOpen, p.MaxSimulOpen)
	}
}

func (s *Store) AdmissionState(ctx context.Context) (AdmissionStatus, error) {
	var state AdmissionStatus
	body, err := s.StrategyCheckpoint(ctx, "account-risk", AdmissionCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(body, &state)
	return state, err
}
