package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
)

const (
	riskFreezeCheckpoint = "risk-freeze-v1"
	riskLiftCheckpoint   = "risk-lift-v1"
)

// RiskLift counts how often a risk freeze of the account was lifted, and when last. The count orders commands
// against the lifts without comparing clocks: a command carries the count its sender read before building it
// (ledger.AccountSnapshot.RiskLifts), and a smaller count than the stored one means a freeze was lifted since.
type RiskLift struct {
	Count    uint64 `json:"count"`
	LiftedMS int64  `json:"lifted_ms"`
}

// Lift policies of a freeze cause. A routine reconciliation clears only causes it can verify against the venue
// (cash, positions, open orders); a sticky cause stays until an explicit act: the start-up reconciliation of a
// restarted process, an operator unfreeze or an exchange alignment, each only when the venue matches.
const (
	FreezeLiftsOnReconcile = "reconcile"
	FreezeSticky           = "sticky"
)

// stickyFreezeCodes are the causes a venue snapshot says nothing about: a robot's own failure.
var stickyFreezeCodes = []string{"factor-source-error", "time-series-source-error", "time-series-hub-facade-error", "time-series-environment-end-error"}

// maxFreezeCauses bounds the record. Causes of one policy are cleared together, so a dropped one changes what is
// listed, never when the account unfreezes: a sticky cause is always kept.
const maxFreezeCauses = 16

// freezeCode is the freezing event id without the occurrence suffix that FreezeFailure appends.
func freezeCode(source string) string {
	if i := strings.LastIndexByte(source, '/'); i > 0 {
		if _, err := strconv.ParseUint(source[i+1:], 10, 64); err == nil {
			return source[:i]
		}
	}
	return source
}

func freezePolicy(code string) string {
	if slices.Contains(stickyFreezeCodes, code) {
		return FreezeSticky
	}
	return FreezeLiftsOnReconcile
}

// RiskFreezeCause is one active reason of a freeze. An empty Policy means FreezeLiftsOnReconcile.
type RiskFreezeCause struct {
	Source  string `json:"source"` // id of the event that first raised this cause
	Reason  string `json:"reason,omitempty"`
	SinceMS int64  `json:"since_ms"`
	Policy  string `json:"policy,omitempty"`
}

// RiskFreeze says what froze the account and when. It describes the current freeze only while the account
// snapshot reports RiskFrozen; the record is rewritten by the next freeze and never clears the flag itself.
// SinceMS is when the account became frozen; Source and Reason repeat the first cause still active.
type RiskFreeze struct {
	SinceMS int64             `json:"since_ms"`
	Source  string            `json:"source"`
	Reason  string            `json:"reason,omitempty"`
	Causes  []RiskFreezeCause `json:"causes,omitempty"`
}

// ActiveCauses lists every cause. A record written without them (or without a policy) is one cause that a
// reconciliation lifts.
func (f RiskFreeze) ActiveCauses() []RiskFreezeCause {
	causes := slices.Clone(f.Causes)
	if len(causes) == 0 && (f.Source != "" || f.SinceMS > 0) {
		causes = []RiskFreezeCause{{Source: f.Source, Reason: f.Reason, SinceMS: f.SinceMS}}
	}
	for i := range causes {
		if causes[i].Policy == "" {
			causes[i].Policy = FreezeLiftsOnReconcile
		}
	}
	return causes
}

func (f RiskFreeze) stickyCauses() []RiskFreezeCause {
	return slices.DeleteFunc(f.ActiveCauses(), func(c RiskFreezeCause) bool { return c.Policy != FreezeSticky })
}

func riskFreezeIn(tx *StoreTxn) (RiskFreeze, error) {
	var rec RiskFreeze
	body, err := tx.Repo.StrategyCheckpoint("account-risk", riskFreezeCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return rec, nil
	}
	if err != nil {
		return rec, err
	}
	err = json.Unmarshal([]byte(body), &rec)
	return rec, err
}

// putRiskFreeze stores the record with the given causes; its first one is repeated at the top.
func putRiskFreeze(tx *StoreTxn, sinceMS int64, causes []RiskFreezeCause) error {
	body, err := json.Marshal(RiskFreeze{SinceMS: sinceMS, Source: causes[0].Source, Reason: causes[0].Reason, Causes: causes})
	if err != nil {
		return err
	}
	return tx.Repo.PutStrategyCheckpoint("account-risk", riskFreezeCheckpoint, string(body))
}

// noteRiskFreeze records a cause of a freeze inside the transaction that sets it. An account that is already
// frozen gains the cause next to the earlier ones; a repeated cause keeps its first record.
func noteRiskFreeze(tx *StoreTxn, source, reason string, atMS int64) error {
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil {
		return err
	}
	code := freezeCode(source)
	cause := RiskFreezeCause{Source: source, Reason: reason, SinceMS: atMS, Policy: freezePolicy(code)}
	since, causes := atMS, []RiskFreezeCause(nil)
	if frozen {
		rec, err := riskFreezeIn(tx)
		if err != nil {
			return err
		}
		if causes = rec.ActiveCauses(); len(causes) > 0 {
			since = rec.SinceMS
		}
	}
	if slices.ContainsFunc(causes, func(c RiskFreezeCause) bool { return freezeCode(c.Source) == code && c.Policy == cause.Policy }) {
		return nil
	}
	if len(causes) < maxFreezeCauses {
		causes = append(causes, cause)
	} else if i := slices.IndexFunc(causes, func(c RiskFreezeCause) bool { return c.Policy != FreezeSticky }); i >= 0 && cause.Policy == FreezeSticky {
		causes[i] = cause
	} else {
		return nil
	}
	return putRiskFreeze(tx, since, causes)
}

// liftRiskFreeze clears, inside a reconciliation transaction, the causes the reconciliation may clear. It returns
// whether the account is to be unfrozen: not while a sticky cause remains, unless liftSticky.
func liftRiskFreeze(tx *StoreTxn, liftSticky bool, atMS int64) (bool, error) {
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil || !frozen {
		return err == nil, err
	}
	if !liftSticky {
		rec, err := riskFreezeIn(tx)
		if err != nil {
			return false, err
		}
		if held := rec.stickyCauses(); len(held) > 0 {
			return false, putRiskFreeze(tx, rec.SinceMS, held)
		}
	}
	return true, noteRiskLift(tx, atMS)
}

// noteRiskLift counts the lift of a freeze inside the transaction that clears it; an account that is not frozen
// has nothing to lift.
func noteRiskLift(tx *StoreTxn, atMS int64) error {
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil || !frozen {
		return err
	}
	lift, err := riskLiftIn(tx)
	if err != nil {
		return err
	}
	body, err := json.Marshal(RiskLift{Count: lift.Count + 1, LiftedMS: atMS})
	if err != nil {
		return err
	}
	return tx.Repo.PutStrategyCheckpoint("account-risk", riskLiftCheckpoint, string(body))
}

func riskLiftIn(tx *StoreTxn) (RiskLift, error) {
	var lift RiskLift
	body, err := tx.Repo.StrategyCheckpoint("account-risk", riskLiftCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return lift, nil
	}
	if err != nil {
		return lift, err
	}
	err = json.Unmarshal([]byte(body), &lift)
	return lift, err
}

// LoadRiskLift reads the lift record (zero value while no freeze was ever lifted).
func (s *Store) LoadRiskLift(ctx context.Context) (RiskLift, error) {
	var lift RiskLift
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		var err error
		lift, err = riskLiftIn(tx)
		return err
	})
	return lift, err
}

// RiskFrozen reports whether the account is frozen.
func (s *Store) RiskFrozen(ctx context.Context) (bool, error) {
	var frozen bool
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		var err error
		frozen, err = tx.Repo.AccountFrozen()
		return err
	})
	return frozen, err
}

// LoadRiskFreeze reads the last freeze record (zero value when none was stored).
func (s *Store) LoadRiskFreeze(ctx context.Context) (RiskFreeze, error) {
	var rec RiskFreeze
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		var err error
		rec, err = riskFreezeIn(tx)
		return err
	})
	return rec, err
}
