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
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ApplyInternalMatch freezes an accepted visible quote and deterministically
// rounds its midpoint down to the instrument tick. It validates both original
// intents at that price and time. This is an attribution event, never a venue
// trade: actual position/cash and exchange fees stay unchanged.
func (s *Store) ApplyInternalMatch(ctx context.Context, match ledger.InternalMatch) (bool, error) {
	price, err := internalMatchPrice(&match)
	if err != nil {
		return false, err
	}
	body, err := ledger.Payload(match)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.Commit(ctx, func(tx *StoreTxn) error {
		fresh, err := s.RecordEvent(tx, match.ID, "InternalFill", body)
		if err != nil || !fresh {
			return err
		}
		if err := s.applyInternalMatchTx(tx, &match, price); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

// internalMatchPrice validates the match and its visible quote and returns the match price: the quote
// midpoint rounded down to the price tick, which must stay inside the quote.
func internalMatchPrice(match *ledger.InternalMatch) (dnum.Dec, error) {
	if err := match.Instrument.Validate(); err != nil {
		return dnum.Dec{}, err
	}
	if err := match.Instrument.CheckExecutionTime(match.AtMS); err != nil {
		return dnum.Dec{}, err
	}
	q := match.Quote
	if !ledger.CanonicalID(match.ID) || !ledger.CanonicalID(match.PlanID) || match.Steps <= 0 || match.BuyIntent == match.SellIntent || !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) || q.AtMS < 0 || q.AtMS > q.ReceivedMS || q.ReceivedMS > match.AtMS || q.ValidUntilMS <= match.AtMS || q.Bar < 0 {
		return dnum.Dec{}, errors.New("execution: invalid or invisible internal quote")
	}
	units, _ := q.Bid.Add(q.Ask).Mul(dnum.RequireFromString("0.5")).QuoRem(match.Instrument.PriceTick, 0)
	price := units.Mul(match.Instrument.PriceTick)
	if price.LessThan(q.Bid) || price.GreaterThan(q.Ask) {
		return dnum.Dec{}, errors.New("execution: rounded midpoint outside accepted quote")
	}
	return price, nil
}

// applyInternalMatchTx books a fresh internal match: the plan and account guards, both counterparty intents,
// then each leg's lot, cash and ledger postings.
func (s *Store) applyInternalMatchTx(tx *StoreTxn, match *ledger.InternalMatch, price dnum.Dec) error {
	if err := s.rejectSettledOption(tx, match.Instrument); err != nil {
		return err
	}
	if err := checkInternalMatchPlan(tx, match); err != nil {
		return err
	}
	buy, sell, err := loadInternalIntents(tx, match, price)
	if err != nil {
		return err
	}
	// Same-strategy crossing is limited to two exits (the strategy closes its
	// own opposite lots); each intent still settles its own lot.
	if buy.Strategy == sell.Strategy && (buy.Kind != ledger.ExitIntent || sell.Kind != ledger.ExitIntent || buy.Lot == sell.Lot) {
		return errors.New("execution: internal counterparties must be distinct strategies")
	}
	reclassified := dnum.Zero
	for _, intent := range []ledger.EligibleIntent{buy, sell} {
		cash, err := s.settleInternalLeg(tx, match, price, &intent)
		if err != nil {
			return err
		}
		reclassified = reclassified.Add(cash)
	}
	if err := s.reclassifyIn(tx, match.Instrument.SettlementCurrency, match.ID, reclassified, match.AtMS); err != nil {
		return err
	}
	return s.CommitAccountEvent(tx, match.ID, dnum.Zero, nil)
}

// checkInternalMatchPlan requires the match's plan to be the live, unexpired, latest plan with no dormant
// conditional on the matched intents, and the account to be neither frozen nor holding an uncertain order.
func checkInternalMatchPlan(tx *StoreTxn, match *ledger.InternalMatch) error {
	planBody, err := tx.Repo.Plan(match.PlanID)
	if err != nil {
		return err
	}
	var plan ledger.Plan
	if err := json.Unmarshal([]byte(planBody), &plan); err != nil {
		return err
	}
	for _, reservation := range plan.ConditionalIntents {
		if reservation.Intent.ID == match.BuyIntent || reservation.Intent.ID == match.SellIntent {
			return errors.New("execution: dormant conditional reservation cannot be internally matched")
		}
	}
	if match.AtMS < plan.DecisionMS || match.AtMS >= plan.ExpiresMS {
		return errors.New("execution: internal plan expired")
	}
	latest, err := tx.Repo.PlanSequence()
	if err != nil {
		return err
	}
	if latest != plan.Sequence {
		return errors.New("execution: internal plan superseded")
	}
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil {
		return err
	}
	if frozen {
		return errors.New("execution: frozen account cannot internally match")
	}
	uncertain, err := tx.Repo.CountUncertainOrders()
	if err != nil {
		return err
	}
	if uncertain > 0 {
		return errors.New("execution: uncertain order blocks internal matching")
	}
	return nil
}

// loadInternalIntents reads the buy and sell intents of the match, evaluates both at the match price and
// requires each to have the matched steps eligible and unallocated.
func loadInternalIntents(tx *StoreTxn, match *ledger.InternalMatch, price dnum.Dec) (buy, sell ledger.EligibleIntent, err error) {
	for n, id := range [2]ledger.VirtualIntentID{match.BuyIntent, match.SellIntent} {
		intentBody, err := tx.Repo.PlanIntentRuntime(match.PlanID, string(id))
		if err != nil {
			return buy, sell, err
		}
		var intent ledger.EligibleIntent
		if err := json.Unmarshal([]byte(intentBody), &intent); err != nil {
			return buy, sell, err
		}
		if intent.Instrument != match.Instrument.ID || (n == 0 && intent.Side != ledger.Buy) || (n == 1 && intent.Side != ledger.Sell) {
			return buy, sell, errors.New("execution: internal intent side/instrument mismatch")
		}
		available, err := intent.Evaluate(price, match.AtMS, match.Quote.Bar)
		if err != nil {
			return buy, sell, err
		}
		allocated, err := tx.Repo.IntentConsumed(string(id))
		if err != nil {
			return buy, sell, err
		}
		if match.Steps > available-allocated {
			return buy, sell, errors.New("execution: internal fill exceeds eligible/unallocated intent")
		}
		if n == 0 {
			buy = intent
		} else {
			sell = intent
		}
	}
	return buy, sell, nil
}

// settleInternalLeg books one counterparty's side of the match on its lot and strategy cash and returns the
// cash it moved.
func (s *Store) settleInternalLeg(tx *StoreTxn, match *ledger.InternalMatch, price dnum.Dec, intent *ledger.EligibleIntent) (dnum.Dec, error) {
	lot, err := s.readLot(tx, intent.Strategy, intent.Lot, match.Instrument)
	if err != nil {
		return dnum.Zero, err
	}
	realized, err := ledger.UpdateLot(&lot, intent.Side, intent.Kind, match.Steps, match.Instrument.Notional(match.Steps, price), dnum.Zero)
	if err != nil {
		return dnum.Zero, err
	}
	if err := s.WriteLot(tx, lot); err != nil {
		return dnum.Zero, err
	}
	cash := ledger.TradeCash(match.Instrument, intent.Side, match.Instrument.Notional(match.Steps, price), realized, dnum.Zero)
	if err := s.addCashIn(tx, match.Instrument.SettlementCurrency, intent.Strategy, cash); err != nil {
		return dnum.Zero, err
	}
	delta := match.Steps
	if intent.Side == ledger.Sell {
		delta = -delta
	}
	postingCash := dnum.Zero
	if match.Instrument.IsCashSettled() {
		postingCash = cash
	}
	if err := s.Ledger(tx, ledger.LedgerEntry{EventID: match.ID, Kind: "InternalFill", Strategy: intent.Strategy, Lot: intent.Lot, QuantityDelta: delta, CashDelta: postingCash, RealizedPnL: realized, AtMS: match.AtMS}); err != nil {
		return dnum.Zero, err
	}
	if err := tx.Repo.InsertInternalAllocation(match.ID, string(intent.ID), match.Steps); err != nil {
		return dnum.Zero, err
	}
	return cash, nil
}

type FundingSettlement struct {
	ID            string
	Instrument    ledger.Instrument
	Mark          dnum.Dec
	Rate          dnum.Dec
	AccountAmount dnum.Dec // authoritative venue settlement, signed cash delta
	// Modelled says there is no venue amount: the account is charged rate × notional of its positions.
	Modelled bool `json:",omitempty"`
	AtMS     int64
}

func (s *Store) ApplyFunding(ctx context.Context, event FundingSettlement) (bool, error) {
	if err := event.Instrument.Validate(); err != nil {
		return false, err
	}
	if event.Instrument.IsOption() {
		return false, errors.New("execution: options have no perpetual funding")
	}
	if !event.Instrument.HasPerpetualFunding() {
		return false, errors.New("execution: spot instruments have no perpetual funding")
	}
	if !ledger.CanonicalID(event.ID) || !event.Mark.IsPositive() || event.AtMS < 0 {
		return false, errors.New("execution: invalid funding settlement")
	}
	body, err := ledger.Payload(event)
	if err != nil {
		return false, err
	}
	applied := false
	currency := event.Instrument.SettlementCurrency
	err = s.Commit(ctx, func(tx *StoreTxn) error {
		fresh, err := s.RecordEvent(tx, event.ID, "Funding", body)
		if err != nil || !fresh {
			return err
		}
		bodies, err := tx.Repo.ActiveLots()
		if err != nil {
			return err
		}
		var lots []ledger.VirtualLot
		for _, b := range bodies {
			var lot ledger.VirtualLot
			if err := json.Unmarshal([]byte(b), &lot); err != nil {
				return err
			}
			if lot.Instrument.ID == event.Instrument.ID {
				lots = append(lots, lot)
			}
		}
		assigned := dnum.Zero
		for _, lot := range lots {
			a, _ := ledger.Payload(lot.Instrument)
			b, _ := ledger.Payload(event.Instrument)
			if a != b {
				return errors.New("execution: funding instrument revision mismatch")
			}
			amount := event.Instrument.FundingCash(lot.SignedSteps, event.Mark, event.Rate)
			lot.Funding = lot.Funding.Add(amount)
			if err := s.WriteLot(tx, lot); err != nil {
				return err
			}
			if err := s.addCashIn(tx, currency, lot.Strategy, amount); err != nil {
				return err
			}
			if err := s.addStrategyTotalsIn(tx, currency, lot.Strategy, dnum.Zero, amount); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: event.ID, Kind: "Funding", Strategy: lot.Strategy, Lot: lot.ID, CashDelta: amount, AtMS: event.AtMS}); err != nil {
				return err
			}
			assigned = assigned.Add(amount)
		}
		externalBody, err := tx.Repo.ExternalPosition(event.Instrument.ID)
		if err == nil {
			var external ledger.VirtualLot
			if err := json.Unmarshal([]byte(externalBody), &external); err != nil {
				return err
			}
			if external.SignedSteps != 0 {
				a, _ := ledger.Payload(external.Instrument)
				b, _ := ledger.Payload(event.Instrument)
				if a != b {
					return errors.New("execution: external funding instrument revision mismatch")
				}
				// Like virtual lots, quarantine accrues the modelled funding for
				// its signed exposure. Only the unexplained remainder is residual;
				// both postings remain in unassigned cash until explicit adoption.
				amount := event.Instrument.FundingCash(external.SignedSteps, event.Mark, event.Rate)
				external.Funding = external.Funding.Add(amount)
				externalBody, err = ledger.Payload(external)
				if err != nil {
					return err
				}
				if err := tx.Repo.PutExternalPosition(event.Instrument.ID, external.SignedSteps, externalBody); err != nil {
					return err
				}
				if err := s.addCashIn(tx, currency, "", amount); err != nil {
					return err
				}
				if err := s.Ledger(tx, ledger.LedgerEntry{EventID: event.ID, Kind: "ExternalFunding", CashDelta: amount, AtMS: event.AtMS}); err != nil {
					return err
				}
				assigned = assigned.Add(amount)
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if event.Modelled {
			// no venue amount: the account settles what a venue charges its net holding, per side, as the Book's
			// funding event (and so the simulated venue) computes it. What the lots' own rounding leaves over is
			// the residual below.
			if event.AccountAmount, err = s.modelledFunding(tx, event); err != nil {
				return err
			}
		}
		residual := event.AccountAmount.Sub(assigned)
		if !residual.IsZero() {
			if err := s.addCashIn(tx, currency, "", residual); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: event.ID, Kind: "FundingReconciliation", CashDelta: residual, AtMS: event.AtMS}); err != nil {
				return err
			}
		}
		if err := s.commitEventCash(tx, event.ID, currency, event.AccountAmount, nil); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

func (s *Store) modelledFunding(tx *StoreTxn, event FundingSettlement) (dnum.Dec, error) {
	b, bi, err := s.txBookFor(tx, event.Instrument)
	if err != nil {
		return dnum.Zero, err
	}
	p, err := b.PeekPosition(bi.ID)
	if err != nil {
		return dnum.Zero, err
	}
	i := event.Instrument
	return i.FundingCash(p.Long.Total(), event.Mark, event.Rate).Add(i.FundingCash(-p.Short.Total(), event.Mark, event.Rate)), nil
}

type ExternalPositionEvent struct {
	ID         string
	Kind       ledger.CashEventKind // ExternalCashChange (manual fill) or Liquidation
	Instrument ledger.Instrument
	Side       ledger.OrderSide
	Steps      int64
	Price      dnum.Dec
	Fee        dnum.Dec
	// FeeOffCash is the part of Fee charged in another asset (see ledger.FillReport).
	FeeOffCash dnum.Dec `json:",omitzero"`
	AtMS       int64
	// Offset is the open/close flag of the trade on a two-sided (hedged) instrument: which side it opened
	// or closed. rule.OffsetNone reduces the opposite side first and opens the rest.
	Offset rule.Offset `json:",omitempty"`
}

// ApplyExternalPosition isolates manual/forced trades in an explicit unassigned
// book and freezes risk. It never guesses a strategy from an instrument name.
func (s *Store) ApplyExternalPosition(ctx context.Context, event ExternalPositionEvent) (bool, error) {
	if err := event.Instrument.Validate(); err != nil {
		return false, err
	}
	if err := event.Instrument.CheckExecutionTime(event.AtMS); err != nil {
		return false, err
	}
	if !ledger.CanonicalID(event.ID) || event.Steps <= 0 || !event.Price.IsPositive() || event.AtMS < 0 || (event.Side != ledger.Buy && event.Side != ledger.Sell) || (event.Kind != ledger.ExternalCashChange && event.Kind != ledger.Liquidation) {
		return false, errors.New("execution: invalid external position event")
	}
	body, err := ledger.Payload(event)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.Commit(ctx, func(tx *StoreTxn) error {
		fresh, err := s.RecordEvent(tx, event.ID, string(event.Kind), body)
		if err != nil || !fresh {
			return err
		}
		if err := s.rejectSettledOption(tx, event.Instrument); err != nil {
			return err
		}
		actual, err := s.ActualPosition(tx, event.Instrument)
		if err != nil {
			return err
		}
		external := ledger.VirtualLot{ID: ledger.VirtualLotID(event.Instrument.ID), Instrument: event.Instrument}
		b, err := tx.Repo.ExternalPosition(event.Instrument.ID)
		if err == nil {
			if err := json.Unmarshal([]byte(b), &external); err != nil {
				return err
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		notional := event.Instrument.Notional(event.Steps, event.Price)
		currency := event.Instrument.SettlementCurrency
		bound, err := s.BoundInstrument(event.Instrument)
		if err != nil {
			return err
		}
		var realized, accountCash dnum.Dec
		if bound.Hedged() {
			// two-sided: the Book books the trade on the side its flag names; writeActual restates both sides
			booked, err := s.bookVenueTrade(tx, bound, event.ID, event.Side, event.Offset, event.Steps, event.Price, notional, event.Fee, event.AtMS)
			if err != nil {
				return err
			}
			realized, accountCash = booked.Realized, booked.Cash
			actual.RealizedPnL, actual.Fees = actual.RealizedPnL.Add(booked.Realized), actual.Fees.Add(event.Fee)
		} else {
			if realized, err = ledger.UpdateLot(&actual, event.Side, ledger.EntryIntent, event.Steps, notional, event.Fee); err != nil {
				return err
			}
			accountCash = ledger.TradeCash(event.Instrument, event.Side, notional, realized, event.Fee)
		}
		virtualRealized, err := ledger.UpdateLot(&external, event.Side, ledger.EntryIntent, event.Steps, notional, event.Fee)
		if err != nil {
			return err
		}
		if err := s.WriteActual(tx, actual); err != nil {
			return err
		}
		b, err = ledger.Payload(external)
		if err != nil {
			return err
		}
		if err := tx.Repo.PutExternalPosition(event.Instrument.ID, external.SignedSteps, b); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, "", ledger.TradeCash(event.Instrument, event.Side, notional, virtualRealized, event.Fee)); err != nil {
			return err
		}
		delta := event.Steps
		if event.Side == ledger.Sell {
			delta = -delta
		}
		postingCash := event.Fee.Neg()
		if event.Instrument.IsCashSettled() {
			postingCash = ledger.TradeCash(event.Instrument, event.Side, notional, virtualRealized, event.Fee)
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: event.ID, Kind: string(event.Kind), QuantityDelta: delta, CashDelta: postingCash, RealizedPnL: virtualRealized, Fee: event.Fee, AtMS: event.AtMS}); err != nil {
			return err
		}
		reclassification := virtualRealized.Sub(realized)
		if event.Instrument.IsCashSettled() {
			reclassification = dnum.Zero
		}
		if err := s.reclassifyIn(tx, currency, event.ID, reclassification, event.AtMS); err != nil {
			return err
		}
		freeze := true
		if err := noteRiskFreeze(tx, event.ID, "external fill on the account", event.AtMS); err != nil {
			return err
		}
		if err := s.commitEventCash(tx, event.ID, currency, accountCash, &freeze); err != nil {
			return err
		}
		if err := s.returnOffCashFee(tx, event.ID, currency, event.FeeOffCash, event.AtMS); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

type AccountReconciliation struct {
	ID          string
	AccountCash dnum.Dec
	Positions   map[string]int64
	// Buckets is the venue's per-side detail (two-sided positions, today's quantity). For instruments whose
	// market distinguishes them, the account book's buckets are restated from it; side totals must agree.
	Buckets map[string]ledger.VenuePosition `json:",omitempty"`
	// FeeAllowance is the most AccountCash may be below the ledger's cash for fees of booked fills that the
	// venue has not stated yet (nil = none). The fees are booked when they are read.
	FeeAllowance *dnum.Dec `json:",omitempty"`
	AtMS         int64
	// LiftSticky marks a reconciliation that is an explicit act (process start-up, operator unfreeze or exchange
	// alignment): it also lifts the freeze causes a routine reconciliation keeps (FreezeSticky).
	LiftSticky bool `json:",omitempty"`
}

// ErrReconciliationCashMismatch: venue cash differs from the settled ledger
// cash. The reconciliation committed nothing. The private report worker uses
// it to fetch funding on demand (a settlement since the last fetch explains
// the difference) and retries once before treating it as a failure.
var ErrReconciliationCashMismatch = startfail.Sentinel("ledger_cash_mismatch", "execution: reconciliation settled cash mismatch")

var ErrReconciliationPositionMismatch = startfail.Sentinel("ledger_position_mismatch", "execution: reconciliation real position mismatch")

// fundingRoundingPrefix identifies the correction of one modelled funding event booked without rounding.
const fundingRoundingPrefix = "funding-rounding/"

// repairFundingRounding corrects a ledger that booked modelled funding charges unrounded, while its venue rounded
// them: when the difference to the venue's cash is exactly what rounding those events removes, it is booked as
// their correction (unassigned cash). Venue-reported amounts are never touched, and any other difference is
// refused. It returns the corrected account cash.
func (s *Store) repairFundingRounding(tx *StoreTxn, event AccountReconciliation, cash dnum.Dec) (dnum.Dec, error) {
	mismatch := startfail.Refuse(fmt.Errorf("%w: venue cash %s, ledger cash %s (difference %s)", ErrReconciliationCashMismatch,
		event.AccountCash, cash, event.AccountCash.Sub(cash)), "ledger_cash_mismatch",
		map[string]any{"venue_cash": event.AccountCash.String(), "ledger_cash": cash.String(), "difference": event.AccountCash.Sub(cash).String(), "currency": s.Key.SettlementDomain})
	type correction struct {
		id     string
		amount dnum.Dec
		atMS   int64
	}
	var corrections []correction
	total, after := dnum.Zero, int64(0)
	for {
		rows, err := tx.Repo.CommittedEvents(after, 512)
		if err != nil {
			return cash, err
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			after = row.Checkpoint
			if row.Kind != "Funding" {
				continue
			}
			body, err := EventJSON(row.Kind, []byte(row.Payload))
			if err != nil {
				return cash, err
			}
			var funding FundingSettlement
			if err := json.Unmarshal([]byte(body), &funding); err != nil {
				return cash, err
			}
			if !funding.Modelled || funding.Instrument.SettlementCurrency != s.Key.SettlementDomain {
				continue
			}
			postings, err := tx.Repo.EventPostings(row.ID)
			if err != nil {
				return cash, err
			}
			posted := dnum.Zero
			for _, p := range postings {
				posted = posted.Add(p.Cash)
			}
			amount := posted.Round(funding.Instrument.MoneyScale).Sub(posted)
			if amount.IsZero() {
				continue
			}
			if _, _, err := tx.Repo.Event(fundingRoundingPrefix + row.ID); err == nil {
				continue
			} else if !errors.Is(err, sql.ErrNoRows) {
				return cash, err
			}
			corrections = append(corrections, correction{row.ID, amount, funding.AtMS})
			total = total.Add(amount)
		}
	}
	if len(corrections) == 0 || !cash.Add(total).Equal(event.AccountCash) {
		return cash, mismatch
	}
	for _, c := range corrections {
		id := fundingRoundingPrefix + c.id
		body, err := ledger.Payload(struct {
			Event  string
			Amount dnum.Dec
		}{c.id, c.amount})
		if err != nil {
			return cash, err
		}
		if _, err := s.RecordEvent(tx, id, "FundingRounding", body); err != nil {
			return cash, err
		}
		if err := s.AddCash(tx, "", c.amount); err != nil {
			return cash, err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: "FundingReconciliation", CashDelta: c.amount, AtMS: c.atMS}); err != nil {
			return cash, err
		}
		if err := s.CommitAccountEvent(tx, id, c.amount, nil); err != nil {
			return cash, err
		}
		log.Warn("execution: corrected an unrounded funding charge of an older build", zap.String("event", c.id), zap.String("amount", c.amount.String()))
	}
	return event.AccountCash, nil
}

var ErrReconciliationUnassigned = errors.New("execution: unassigned open position requires explicit attribution")

// Reconcile validates, rather than overwrites, the ledger against an
// authoritative account snapshot. Unassigned open positions and uncertain
// orders keep admission frozen; their attribution needs an explicit migration.
func (s *Store) Reconcile(ctx context.Context, event AccountReconciliation) (bool, error) {
	if !ledger.CanonicalID(event.ID) || event.AtMS < 0 {
		return false, errors.New("execution: invalid reconciliation")
	}
	body, err := ledger.Payload(event)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.Commit(ctx, func(tx *StoreTxn) error {
		fresh, err := s.RecordEvent(tx, event.ID, "ReconciliationSnapshot", body)
		if err != nil || !fresh {
			return err
		}
		cash, err := tx.Repo.AccountCash()
		if err != nil {
			return err
		}
		if short := cash.Sub(event.AccountCash); event.FeeAllowance != nil && short.IsPositive() && !short.GreaterThan(*event.FeeAllowance) {
			log.Warn("execution: venue cash is below the ledger while order fees are not read yet; they are booked when the venue states them",
				zap.String("shortfall", short.String()), zap.String("allowance", event.FeeAllowance.String()))
		} else if !cash.Equal(event.AccountCash) {
			if cash, err = s.repairFundingRounding(tx, event, cash); err != nil {
				return err
			}
		}
		bodies, err := tx.Repo.ActualPositions()
		if err != nil {
			return err
		}
		seen := make(map[string]bool)
		for _, b := range bodies {
			var position ledger.VirtualLot
			if err := json.Unmarshal([]byte(b), &position); err != nil {
				return err
			}
			if event.Positions[position.Instrument.ID] != position.SignedSteps {
				return fmt.Errorf("%w: %s ledger %s, venue %s", ErrReconciliationPositionMismatch, position.Instrument.ID,
					quantityOf(position.Instrument, position.SignedSteps), quantityOf(position.Instrument, event.Positions[position.Instrument.ID]))
			}
			seen[position.Instrument.ID] = true
		}
		for id, n := range event.Positions {
			if !seen[id] && n != 0 {
				return errors.New("execution: unexplained venue position")
			}
		}
		blocked, err := tx.Repo.CountExternalPositions()
		if err != nil {
			return err
		}
		if blocked > 0 {
			return ErrReconciliationUnassigned
		}
		blocked, err = tx.Repo.CountUncertainOrders()
		if err != nil {
			return err
		}
		if blocked > 0 {
			return errors.New("execution: unresolved orders block reconciliation")
		}
		if err := s.bookVenueBuckets(tx, event); err != nil {
			return err
		}
		lift, err := liftRiskFreeze(tx, event.LiftSticky, event.AtMS)
		if err != nil {
			return err
		}
		var freeze *bool
		if lift {
			freeze = new(bool)
		}
		if err := s.CommitAccountEvent(tx, event.ID, dnum.Zero, freeze); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

func quantityOf(instrument ledger.Instrument, steps int64) string {
	return dnum.NewFromInt(steps).Mul(instrument.QuantityStep).String()
}
