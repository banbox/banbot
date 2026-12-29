package account

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The registration record. A Hub account is registered by a declaration (instruments, strategy capital, risk
// limits, paper costs, position mode ...). The ledger keeps the declaration the account is registered with, with a
// revision, and an audit entry per amendment, in the same transactions as the cash events and the policy changes
// they belong to: the ledger is the one authority of what is registered, so a restart after any crash converges on
// what the ledger says and an amendment is never applied twice. The declaration is opaque here; its owner (the
// entry package) builds it and the changes it implies.

// RegistrationStrategy is the pseudo strategy whose checkpoints hold the registration record and its audit.
const RegistrationStrategy ledger.StrategyID = "hub-registration"

const (
	registrationCurrent     = "current-v1"
	registrationAuditPrefix = "amendment-"
)

// Verdicts of a registration change (RegistrationChange.Verdict).
const (
	// VerdictApply: the change is applied at start.
	VerdictApply = "will_apply"
	// VerdictRefuse: the change is refused (Reason says why).
	VerdictRefuse = "will_refuse"
	// VerdictAtStart: the change needs the account's balance or positions, so it can only be decided at start.
	VerdictAtStart = "decided_at_start"
	// VerdictApplied: the audit verdict of a change that was applied.
	VerdictApplied = "applied"
)

// RegistrationChange is one field of a declaration that differs from the registered one, with the rule that
// decides it. It is the line of the typed refusal, of the audit entry and of `tool validate-config`.
type RegistrationChange struct {
	// Field is the registration field (instruments, capital, account_capital, strategy_gross_limit, margin_rate,
	// max_account_margin, max_virtual_gross, leverage, margin_mode, market, paper_cash, paper_fee, paper_slippage,
	// position_mode, paper_funding, exchange, takeover); ConfigKey the configuration key it is written under.
	Field     string `json:"field"`
	ConfigKey string `json:"config_key,omitempty"`
	// Subject is the instrument ID or the strategy ID the change is about ("" for an account field).
	Subject    string `json:"subject,omitempty"`
	Registered string `json:"registered"`
	Declared   string `json:"declared"`
	// Rule is the stable code of the rule (registration_*), Verdict one of the Verdict constants.
	Rule    string `json:"rule"`
	Verdict string `json:"verdict"`
	Reason  string `json:"reason,omitempty"`
}

// RegistrationRefusedError is the refusal of a declaration that differs from the registered one: it names every
// refused field with its registered and declared value and the reason.
type RegistrationRefusedError struct {
	Changes []RegistrationChange
}

func (e *RegistrationRefusedError) Error() string {
	var b strings.Builder
	b.WriteString("registration change refused:")
	for i, c := range e.Changes {
		if i > 0 {
			b.WriteString(";")
		}
		b.WriteString(" ")
		b.WriteString(c.Field)
		if c.Subject != "" {
			b.WriteString("[" + c.Subject + "]")
		}
		fmt.Fprintf(&b, " (registered %s, declared %s): %s [%s]", c.Registered, c.Declared, c.Reason, c.Rule)
	}
	return b.String()
}

// RegistrationRecord is the declaration the ledger is registered with.
type RegistrationRecord struct {
	Revision    int64
	Declaration json.RawMessage
}

// RegistrationState is what the ledger knows about its registration.
type RegistrationState struct {
	// Bootstrapped: the ledger has events (its capital was imported); an unbootstrapped ledger is still being
	// declared and binds nothing.
	Bootstrapped bool
	// Record is nil when none was written (an unbootstrapped ledger, or one that predates the record).
	Record *RegistrationRecord
}

func (s *SharedAccount) registrationRecord(ctx context.Context) (*RegistrationRecord, error) {
	body, err := s.AccountStore.StrategyCheckpoint(ctx, RegistrationStrategy, registrationCurrent)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record RegistrationRecord
	if err := json.Unmarshal(body, &record); err != nil {
		return nil, fmt.Errorf("execution: invalid registration record: %w", err)
	}
	return &record, nil
}

func (s *SharedAccount) saveRegistrationRecord(ctx context.Context, record RegistrationRecord) error {
	body, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return s.AccountStore.SaveStrategyCheckpoint(ctx, RegistrationStrategy, registrationCurrent, body)
}

// RegistrationState reads the registration record of the account's ledger.
func (b *SharedAccountBorrow) RegistrationState(caller context.Context) (RegistrationState, error) {
	var state RegistrationState
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, caller)
			defer done()
			snapshot, err := s.AccountStore.Snapshot(ctx)
			if err != nil {
				return err
			}
			state.Bootstrapped = snapshot.Checkpoint != 0
			state.Record, err = s.registrationRecord(ctx)
			return err
		})
	})
	return state, err
}

// AdoptRegistration writes the record of a ledger that has none (one created before the record existed): the
// caller proves the declaration from the host's own file. An existing record is never replaced.
func (b *SharedAccountBorrow) AdoptRegistration(caller context.Context, record RegistrationRecord) error {
	return b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, caller)
			defer done()
			return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
				existing, err := s.registrationRecord(ctx)
				if err != nil || existing != nil {
					return err
				}
				return s.saveRegistrationRecord(ctx, record)
			})
		})
	})
}

// RegistrationAudit returns the audit entries of the amendments after revision, oldest first.
func (b *SharedAccountBorrow) RegistrationAudit(caller context.Context, after int64) ([]json.RawMessage, error) {
	var entries []json.RawMessage
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, caller)
			defer done()
			cursor := ""
			if after > 0 {
				cursor = registrationAuditName(after)
			}
			for {
				page, err := s.AccountStore.StrategyCheckpointsAfter(ctx, RegistrationStrategy, registrationAuditPrefix, cursor, 128)
				if err != nil {
					return err
				}
				for _, item := range page {
					entries = append(entries, item.Payload)
					cursor = item.Name
				}
				if len(page) < 128 {
					return nil
				}
			}
		})
	})
	return entries, err
}

func registrationAuditName(revision int64) string {
	return fmt.Sprintf("%s%020d", registrationAuditPrefix, revision)
}

// RequirementKind is a state condition of the account an amendment needs.
type RequirementKind string

const (
	// RequireInstrumentIdle: no position, order or carried target in the instrument (Subject), and no registered
	// strategy that the declaration does not name (RegistrationAmendment.Declared) declares it.
	RequireInstrumentIdle RequirementKind = "instrument_idle"
	// RequireStrategyFlat: the strategy (Subject) holds no lot, order or carried target.
	RequireStrategyFlat RequirementKind = "strategy_flat"
	// RequireAccountFlat: the account holds no position and no open order.
	RequireAccountFlat RequirementKind = "account_flat"
)

// RegistrationRequirement ties a state condition to the change (index into RegistrationAmendment.Changes) that
// needs it.
type RegistrationRequirement struct {
	Change  int
	Kind    RequirementKind
	Subject string
}

// StrategyAmendment is the new capital and gross limit of a registered strategy, or a strategy the declaration
// adds (New). Instruments is the contributor allowlist of a strategy with a contributor registration.
type StrategyAmendment struct {
	Strategy            ledger.StrategyID
	New                 bool
	Capital, OldCapital dnum.Dec
	GrossLimit          dnum.Dec
	Instruments         []string
	CapitalChange       int // index of the change to blame when its cash is not there (-1 = none)
}

// RegistrationAmendment is one atomic change of what an account is registered with. Everything in it is applied in
// one ledger transaction (with the simulated venue's journal entry when Paper is set), or nothing is.
type RegistrationAmendment struct {
	// Revision is the revision the amendment creates (the stored one + 1); an amendment whose revision the ledger
	// already holds is a no-op.
	Revision int64
	AtMS     int64
	// Declaration is the new current declaration, Audit the audit entry stored under the revision.
	Declaration json.RawMessage
	Audit       json.RawMessage
	Changes     []RegistrationChange
	// Declared are the strategies the declaration names; the registered ones it does not are untouched.
	Declared []ledger.StrategyID
	// Requirements are the state conditions of the changes.
	Requirements []RegistrationRequirement
	// Policy is the full new account policy (nil = unchanged).
	Policy     *store.AccountPolicy
	Strategies []StrategyAmendment
	// DeclaredCapital is the account capital the venue's settled cash must cover (zero = none); CashChange the
	// change to blame when it does not.
	DeclaredCapital dnum.Dec
	CashChange      int
	// ImportCash books the difference between the venue's settled cash and the ledger's as unassigned cash (the
	// deposit or withdrawal the capital change stands for): an exact Reconciliation event, so the ledger equals the
	// venue afterwards.
	ImportCash bool
	// Paper moves the simulated venue's cash and costs in the same transaction.
	Paper *PaperAmendment
}

// exposure is what an account holds, by strategy and by instrument.
type exposure struct {
	strategies  map[ledger.StrategyID]bool
	instruments map[string]bool
	any         bool
}

func exposureOf(snapshot ledger.AccountSnapshot, plan ledger.Plan, venue ledger.VenueSnapshot) exposure {
	e := exposure{strategies: map[ledger.StrategyID]bool{}, instruments: map[string]bool{}}
	hold := func(strategy ledger.StrategyID, instrument string) {
		e.any = true
		if strategy != "" {
			e.strategies[strategy] = true
		}
		if instrument != "" {
			e.instruments[instrument] = true
		}
	}
	for _, lot := range snapshot.Lots {
		if lot.Open() {
			hold(lot.Strategy, lot.Instrument.ID)
		}
	}
	for _, position := range snapshot.ActualPositions {
		if position.Open() {
			hold("", position.Instrument.ID)
		}
	}
	for _, position := range snapshot.ExternalPositions {
		if position.Open() {
			hold("", position.Instrument.ID)
		}
	}
	for _, order := range snapshot.Orders {
		hold("", order.Intent.Instrument.ID)
		for _, a := range order.Intent.Allocations {
			hold(a.Strategy, "")
		}
	}
	for _, target := range plan.Targets {
		if target.SignedSteps != 0 {
			hold(target.Strategy, target.Instrument)
		}
	}
	for id, steps := range venue.Positions {
		if steps != 0 {
			hold("", id)
		}
	}
	if len(venue.OpenOrders) > 0 {
		e.any = true
	}
	return e
}

// AmendRegistration applies the amendment: it checks every requirement against the ledger and the venue, and then
// in one transaction replaces the policy, moves the capital between the unassigned cash and the strategies,
// books the venue cash difference, rewrites the contributor registrations and stores the new record and its audit
// entry. A condition that does not hold is returned as *RegistrationRefusedError with nothing written.
func (b *SharedAccountBorrow) AmendRegistration(caller context.Context, a RegistrationAmendment) error {
	if a.Revision < 1 || len(a.Declaration) == 0 || len(a.Audit) == 0 {
		return errors.New("execution: invalid registration amendment")
	}
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, caller)
			defer done()
			if !s.Opts.AuthoritativeSnapshot {
				return errors.New("execution: registration amendment requires authoritative account inventory")
			}
			venue, err := s.Opts.Adapter.Snapshot(ctx)
			if err != nil {
				return err
			}
			venueCash, err := dnum.NewFromString(venue.Cash)
			if err != nil {
				return err
			}
			if _, err := s.restateRounding(ctx, venueCash, a.AtMS); err != nil {
				return err
			}
			part := func(ctx context.Context, cash dnum.Dec) error { return s.amendLedger(ctx, a, venue, cash) }
			if a.Paper != nil {
				// the simulated venue refuses a cost change while it holds anything, before the ledger is asked: name
				// the fields the way the transaction does
				if err := s.precheckRegistration(ctx, a, venue); err != nil {
					return err
				}
				simulated, ok := AsSimulated(s.Opts.Adapter)
				if !ok {
					return errors.New("execution: a paper amendment needs the simulated venue")
				}
				return simulated.AmendWith(ctx, *a.Paper, func(ctx context.Context, cash dnum.Dec) error { return part(ctx, cash) })
			}
			return s.AccountStore.Atomically(ctx, func(ctx context.Context) error { return part(ctx, venueCash) })
		})
	})
	if err == nil {
		b.service.NotifyCommitted()
	}
	return err
}

// precheckRegistration evaluates the requirements outside the transaction (the transaction repeats them).
func (s *SharedAccount) precheckRegistration(ctx context.Context, a RegistrationAmendment, venue ledger.VenueSnapshot) error {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	plan, err := s.AccountStore.LatestPlan(ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	refused, err := s.checkRequirements(ctx, a, exposureOf(snapshot, plan, venue), venue)
	if err != nil || len(refused) == 0 {
		return err
	}
	return &RegistrationRefusedError{Changes: refused}
}

func (s *SharedAccount) amendLedger(ctx context.Context, a RegistrationAmendment, venue ledger.VenueSnapshot, venueCash dnum.Dec) error {
	record, err := s.registrationRecord(ctx)
	if err != nil {
		return err
	}
	if record == nil {
		return errors.New("execution: registration amendment needs the registration record")
	}
	if record.Revision >= a.Revision {
		return nil // applied by an earlier start: never twice
	}
	if record.Revision != a.Revision-1 {
		return fmt.Errorf("execution: registration revision conflict: stored %d, amendment %d", record.Revision, a.Revision)
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	plan, err := s.AccountStore.LatestPlan(ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	held := exposureOf(snapshot, plan, venue)
	refused, err := s.checkRequirements(ctx, a, held, venue)
	if err != nil {
		return err
	}
	// cash: what the unassigned cash is after the venue difference and the capital moves
	gap := dnum.Zero
	if a.ImportCash {
		gap = venueCash.Sub(snapshot.AccountSettledCash)
	}
	if !gap.IsZero() {
		// The ledger and the venue cash differ. The ledger has no tolerance (reconcile freezes the account on any
		// difference), so the difference is booked as a deposit or withdrawal only where nothing else can explain it.
		if _, simulated := AsSimulated(s.Opts.Adapter); simulated {
			// a simulated venue is always in step with its ledger: the only difference is the paper cash change the
			// declaration itself makes
			expected := dnum.Zero
			if a.Paper != nil {
				expected = a.Paper.CashDelta
			}
			if !gap.Equal(expected) {
				refused = append(refused, a.blame(a.cashChange(), fmt.Sprintf("the simulated venue cash differs from the ledger by %s, not by the declared paper cash change %s", gap, expected)))
			}
		} else if held.any || len(venue.OpenOrders) > 0 {
			// with positions or orders open the difference may be an unbooked fill, fee or funding payment
			refused = append(refused, a.blame(a.cashChange(), fmt.Sprintf("the venue's settled cash (%s) differs from the ledger's (%s) while the account holds positions or open orders, so the difference cannot be told from an unbooked fill, fee or funding payment: close them (or let the account reconcile) first", venueCash, snapshot.AccountSettledCash)))
		}
	}
	unassigned := snapshot.UnassignedCash.Add(gap)
	var moves []ledger.CashPosting
	moved := dnum.Zero
	for _, st := range a.Strategies {
		delta := st.Capital.Sub(st.OldCapital)
		if st.New {
			delta = st.Capital
		}
		if delta.IsZero() {
			continue
		}
		if delta.IsNegative() && snapshot.SyntheticStrategyCash[st.Strategy].LessThan(delta.Neg()) {
			refused = append(refused, a.blame(st.CapitalChange, fmt.Sprintf("strategy %s holds %s cash, less than the %s the capital is lowered by", st.Strategy, snapshot.SyntheticStrategyCash[st.Strategy], delta.Neg())))
		}
		if st.New && !snapshot.SyntheticStrategyCash[st.Strategy].IsZero() {
			refused = append(refused, a.blame(st.CapitalChange, "the new strategy already holds cash"))
		}
		moves = append(moves, ledger.CashPosting{Strategy: st.Strategy, Amount: delta})
		moved = moved.Add(delta)
	}
	if !moved.IsZero() || !gap.IsZero() {
		if snapshot.RiskFrozen {
			refused = append(refused, a.blame(a.cashChange(), "the account's risk is frozen; reconcile it before its capital changes"))
		}
		if unassigned.Sub(moved).IsNegative() {
			refused = append(refused, a.blame(a.cashChange(), fmt.Sprintf("the capital raise needs %s more unassigned cash than the account holds (venue settled cash %s, ledger settled cash %s, unassigned %s): fund the venue account first or lower the declared capital", moved.Sub(unassigned), venueCash, snapshot.AccountSettledCash, snapshot.UnassignedCash)))
		}
	}
	// a simulated venue's cash is declared (paper_cash) and moves with its fills: the capital is covered by the
	// unassigned cash above, and only a real venue's balance is compared with the declaration
	if _, simulated := AsSimulated(s.Opts.Adapter); !simulated && a.DeclaredCapital.IsPositive() && a.DeclaredCapital.GreaterThan(venueCash) {
		refused = append(refused, a.blame(a.CashChange, fmt.Sprintf("the declared account capital %s exceeds the settled cash %s the venue holds: fund the account or lower wallet_amounts", a.DeclaredCapital, venueCash)))
	}
	if len(refused) > 0 {
		return &RegistrationRefusedError{Changes: refused}
	}
	if a.Policy != nil {
		if err := s.AccountStore.AmendAccountPolicy(ctx, *a.Policy); err != nil {
			return err
		}
	}
	if !gap.IsZero() {
		if _, err := s.AccountStore.ApplyCashEvent(ctx, ledger.CashEvent{ID: fmt.Sprintf("registration-amend-%d-cash", a.Revision), Kind: ledger.Reconciliation, AccountDelta: gap, Postings: []ledger.CashPosting{{Amount: gap}}, AtMS: a.AtMS}); err != nil {
			return err
		}
	}
	if len(moves) > 0 {
		sort.Slice(moves, func(i, j int) bool { return moves[i].Strategy < moves[j].Strategy })
		postings := append([]ledger.CashPosting{{Amount: moved.Neg()}}, moves...)
		if _, err := s.AccountStore.ApplyCashEvent(ctx, ledger.CashEvent{ID: fmt.Sprintf("registration-amend-%d-capital", a.Revision), Kind: ledger.CapitalTransfer, Postings: postings, AtMS: a.AtMS}); err != nil {
			return err
		}
	}
	if err := s.amendContributors(ctx, a); err != nil {
		return err
	}
	if err := s.saveRegistrationRecord(ctx, RegistrationRecord{Revision: a.Revision, Declaration: a.Declaration}); err != nil {
		return err
	}
	return s.AccountStore.SaveStrategyCheckpoint(ctx, RegistrationStrategy, registrationAuditName(a.Revision), a.Audit)
}

func (a RegistrationAmendment) blame(index int, reason string) RegistrationChange {
	if index >= 0 && index < len(a.Changes) {
		c := a.Changes[index]
		c.Verdict, c.Reason = VerdictRefuse, reason
		return c
	}
	return RegistrationChange{Field: "capital", Verdict: VerdictRefuse, Rule: "registration_capital_unfunded", Reason: reason}
}

// cashChange is the change a cash shortfall is blamed on: the first capital raise.
func (a RegistrationAmendment) cashChange() int {
	for _, st := range a.Strategies {
		if st.CapitalChange >= 0 && (st.New || st.Capital.GreaterThan(st.OldCapital)) {
			return st.CapitalChange
		}
	}
	return a.CashChange
}

// checkRequirements evaluates the state conditions; a held condition names its change.
func (s *SharedAccount) checkRequirements(ctx context.Context, a RegistrationAmendment, held exposure, venue ledger.VenueSnapshot) ([]RegistrationChange, error) {
	var refused []RegistrationChange
	for _, r := range a.Requirements {
		switch r.Kind {
		case RequireAccountFlat:
			if held.any {
				refused = append(refused, a.blame(r.Change, "the account holds positions or open orders; close them first"))
			}
		case RequireStrategyFlat:
			if held.strategies[ledger.StrategyID(r.Subject)] {
				refused = append(refused, a.blame(r.Change, fmt.Sprintf("strategy %s holds positions or open orders; close them first", r.Subject)))
			}
		case RequireInstrumentIdle:
			if held.instruments[r.Subject] || len(venue.OpenOrders) > 0 {
				refused = append(refused, a.blame(r.Change, fmt.Sprintf("instrument %s has a position or an open order; close it first", r.Subject)))
				continue
			}
			absent, err := s.absentStrategies(ctx, a.Declared)
			if err != nil {
				return nil, err
			}
			for _, absent := range absent {
				body, err := s.AccountStore.StrategyCheckpoint(ctx, absent, HubContributorCheckpoint)
				if errors.Is(err, sql.ErrNoRows) {
					refused = append(refused, a.blame(r.Change, fmt.Sprintf("registered strategy %s is not in this configuration and declares no instrument list: include it, or keep the instrument", absent)))
					continue
				}
				if err != nil {
					return nil, err
				}
				var registration HubContributorRegistration
				if err := json.Unmarshal(body, &registration); err != nil {
					return nil, err
				}
				if slices.Contains(registration.Instruments, r.Subject) {
					refused = append(refused, a.blame(r.Change, fmt.Sprintf("registered strategy %s, which is not in this configuration, declares instrument %s", absent, r.Subject)))
				}
			}
		default:
			return nil, fmt.Errorf("execution: unknown registration requirement %q", r.Kind)
		}
	}
	return refused, nil
}

// amendContributors writes the contributor registrations the amendment changes or adds. The registration
// allowlist is the declared instruments of the strategy's robot; a bootstrap strategy has none.
func (s *SharedAccount) amendContributors(ctx context.Context, a RegistrationAmendment) error {
	for _, st := range a.Strategies {
		if !st.New {
			prior, err := s.AccountStore.StrategyCheckpoint(ctx, st.Strategy, HubContributorCheckpoint)
			if errors.Is(err, sql.ErrNoRows) {
				continue // a bootstrap strategy: no contributor registration to rewrite
			}
			if err != nil {
				return err
			}
			var registration HubContributorRegistration
			if err := json.Unmarshal(prior, &registration); err != nil {
				return err
			}
			registration.Capital, registration.GrossLimit = st.Capital, st.GrossLimit
			if st.Instruments != nil {
				registration.Instruments = slices.Clone(st.Instruments)
				sort.Strings(registration.Instruments)
			}
			body, err := json.Marshal(registration)
			if err != nil {
				return err
			}
			if err := s.AccountStore.SaveStrategyCheckpoint(ctx, st.Strategy, HubContributorCheckpoint, body); err != nil {
				return err
			}
			continue
		}
		registration, err := normalizeContributor(HubContributorRegistration{Strategy: st.Strategy, PolicyVersion: "hub-v1", Capital: st.Capital, GrossLimit: st.GrossLimit, Instruments: st.Instruments})
		if err != nil {
			return err
		}
		body, err := json.Marshal(registration)
		if err != nil {
			return err
		}
		if err := s.AccountStore.SaveStrategyCheckpoint(ctx, st.Strategy, HubContributorCheckpoint, body); err != nil {
			return err
		}
	}
	return nil
}

// absentStrategies are the strategies the account policy has registered that the declaration does not name.
func (s *SharedAccount) absentStrategies(ctx context.Context, declared []ledger.StrategyID) ([]ledger.StrategyID, error) {
	policy, err := s.AccountStore.AccountPolicy(ctx)
	if err != nil {
		return nil, err
	}
	var absent []ledger.StrategyID
	for id := range policy.StrategyGrossLimits {
		if !slices.Contains(declared, id) {
			absent = append(absent, id)
		}
	}
	slices.Sort(absent)
	return absent, nil
}

// StartRefusal implements startfail.Refusal.
func (e *RegistrationRefusedError) StartRefusal() (string, map[string]any) {
	return "registration_change_refused", map[string]any{"changes": e.Changes}
}
