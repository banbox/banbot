package account

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Aligning the ledger with the exchange is the operator's answer to a freeze caused by fills the robot did not
// send (a manual close or reduction on the venue). Only venue-proven fills change the ledger: they are booked like
// any external fill, netted against the opposite strategy lots, and the result must reconcile exactly with the
// venue (cash and positions) or nothing at all is written.

// ExternalReduction is the event payload of an alignment; ExternalReductionKind names the event.
type ExternalReduction = store.ExternalReduction

const ExternalReductionKind = store.ExternalReductionKind

// alignMargin widens the venue history window for clock differences between this host and the venue.
const alignMargin = 2 * time.Minute

// ExternalOrderFills is one finished order placed outside this execution account with its exact fills.
type ExternalOrderFills struct {
	Symbol     string
	ExchangeID string
	Instrument ledger.Instrument
	Events     []store.ExternalPositionEvent
}

// ExternalFillSource is the optional adapter capability behind alignment.
type ExternalFillSource interface {
	ExternalFills(ctx context.Context, instruments []string, sinceMS int64) ([]ExternalOrderFills, error)
}

// AlignedOrder is an external order an alignment books.
type AlignedOrder struct {
	Symbol     string `json:"symbol"`
	ExchangeID string `json:"exchange_id"`
	Side       string `json:"side"`
	Quantity   string `json:"quantity"`
	Price      string `json:"price"`
	Fee        string `json:"fee"`
	AtMS       int64  `json:"at_ms"`
}

// AlignedLot is a strategy position an alignment reduces.
type AlignedLot struct {
	Symbol      string `json:"symbol"`
	Strategy    string `json:"strategy"`
	Lot         string `json:"lot"`
	Before      string `json:"before"`
	After       string `json:"after"`
	Price       string `json:"price"`
	Fee         string `json:"fee"`
	RealizedPnL string `json:"realized_pnl"`
}

// Alignment is what aligning the ledger with the exchange would do (or did). With Blockers nothing can be written.
type Alignment struct {
	Orders []AlignedOrder `json:"orders,omitempty"`
	Lots   []AlignedLot   `json:"lots,omitempty"`
	// CancelOrders are the robot's own working orders of the affected instruments, cancelled before aligning.
	CancelOrders []string `json:"cancel_orders,omitempty"`
	LedgerCash   string   `json:"ledger_cash"`
	VenueCash    string   `json:"venue_cash"`
	Currency     string   `json:"currency"`
	Blockers     []string `json:"blockers,omitempty"`
	// Digest names the facts above; applying requires the digest of the preview the operator confirmed.
	Digest  string `json:"digest"`
	Applied bool   `json:"applied"`
	// bookedDigest covers the facts that get booked (Digest without the orders to cancel).
	bookedDigest string
}

var errAlignDryRun = errors.New("execution: alignment preview")

// PreviewAlignment reports what ApplyAlignment would change. It books nothing.
func (b *SharedAccountBorrow) PreviewAlignment(ctx context.Context) (Alignment, error) {
	if err := b.refreshForAlignment(ctx); err != nil {
		return Alignment{}, err
	}
	return b.align(ctx, nil)
}

// ApplyAlignment books the confirmed alignment, lifts the freeze and restarts a stopped report worker. digest must
// be the one PreviewAlignment returned: if the venue or the ledger moved in between, nothing is written and the new
// facts are returned. by names the operator.
func (b *SharedAccountBorrow) ApplyAlignment(ctx context.Context, digest, by string) (Alignment, error) {
	if err := b.refreshForAlignment(ctx); err != nil {
		return Alignment{}, err
	}
	preview, err := b.align(ctx, nil)
	if err != nil || len(preview.Blockers) > 0 || preview.Digest != digest {
		if err == nil && preview.Digest != digest {
			preview.Blockers = append(preview.Blockers, alignChanged)
		}
		return preview, err
	}
	// The robot's working orders of the affected instruments would act on positions that no longer exist.
	for _, id := range preview.CancelOrders {
		var now int64
		if err := b.Use(func(s *SharedAccount) error {
			now = s.Opts.Timing.WithDefaults().Clock.NowMS()
			return nil
		}); err != nil {
			return preview, err
		}
		if err := b.Cancel(id, now); err != nil {
			return preview, fmt.Errorf("execution: cancel the robot's order %s before aligning: %w", id, err)
		}
	}
	// the venue is read again: only what was confirmed is booked
	result, err := b.align(ctx, &preview)
	if err != nil || !result.Applied {
		return result, err
	}
	log.Warn("execution: the ledger was aligned with the exchange", zap.String("account", b.AccountKey().Account),
		zap.String("by", by), zap.Int("external_orders", len(result.Orders)), zap.Int("lots", len(result.Lots)))
	if err := b.restartReports(ctx); err != nil {
		return result, fmt.Errorf("execution: restart private account reports (restart the process): %w", err)
	}
	b.service.NotifyCommitted()
	return result, nil
}

// refreshForAlignment settles the robot's own orders and venue cash flows first, so that what remains different is
// what the operator has to decide on.
func (b *SharedAccountBorrow) refreshForAlignment(ctx context.Context) error {
	// Only a frozen account needs it, and the refresh below would make a healthy one unready for a while.
	snapshot, err := b.Snapshot(ctx)
	if err != nil {
		return err
	}
	if !snapshot.RiskFrozen {
		return errors.New("execution: the account is not frozen; there is nothing to align")
	}
	if err := b.RecoverPersisted(ctx); err != nil {
		return err
	}
	var recovery interface {
		RecoverCash(context.Context, *SharedAccountBorrow) error
	}
	if err := b.Use(func(s *SharedAccount) error {
		recovery, _ = s.Opts.Adapter.(interface {
			RecoverCash(context.Context, *SharedAccountBorrow) error
		})
		return nil
	}); err != nil || recovery == nil {
		return err
	}
	return recovery.RecoverCash(ctx, b)
}

const alignChanged = "the exchange or the ledger changed since the preview; review the new facts"

// align previews the alignment (confirmed nil) or books it if the facts still are those of confirmed.
func (b *SharedAccountBorrow) align(callerCtx context.Context, confirmed *Alignment) (Alignment, error) {
	var out Alignment
	// A report being recovered right now may still record its freeze. Wait outside Use: the worker needs it.
	if err := b.service.awaitReconcileCycle(b.Ctx, callerCtx); err != nil {
		return out, err
	}
	err := b.Use(func(s *SharedAccount) error {
		source, _ := s.Opts.Adapter.(ExternalFillSource)
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, b.Ctx)
			defer done()
			ctx, callerDone := JoinedOperationContext(ctx, callerCtx)
			defer callerDone()
			ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			var err error
			out, err = s.alignLocked(ctx, source, confirmed)
			return err
		})
	})
	return out, err
}

// alignFacts is what the venue and the ledger say before anything is written.
type alignFacts struct {
	venue  ledger.VenueSnapshot
	local  ledger.AccountSnapshot
	cash   dnum.Dec
	fills  []ExternalOrderFills
	events []store.ExternalPositionEvent
	// symbols names the instruments of the fills.
	symbols map[string]string
}

func (s *SharedAccount) alignLocked(ctx context.Context, source ExternalFillSource, confirmed *Alignment) (Alignment, error) {
	out := Alignment{Currency: s.AccountStore.Account().SettlementDomain}
	facts, err := s.gatherAlignment(ctx, source, &out)
	if err != nil {
		return out, err
	}
	now := s.Opts.Timing.WithDefaults().Clock.NowMS()
	err = s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
		if err := s.bookAlignment(ctx, facts, now, &out); err != nil {
			return err
		}
		out.bookedDigest = bookedDigest(out, facts.events)
		if confirmed != nil && len(out.Blockers) == 0 && (out.bookedDigest != confirmed.bookedDigest || len(out.CancelOrders) > 0) {
			out.Blockers = append(out.Blockers, alignChanged)
		}
		if confirmed == nil || len(out.Blockers) > 0 {
			return errAlignDryRun
		}
		return nil
	})
	out.Digest = alignmentDigest(out, facts.events)
	if errors.Is(err, errAlignDryRun) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	out.Applied, s.Ready = true, true
	s.stickyHeld.Store(false)
	return out, nil
}

// gatherAlignment reads the venue and the ledger, the external fills behind their differences and the robot's
// working orders on the affected instruments.
func (s *SharedAccount) gatherAlignment(ctx context.Context, source ExternalFillSource, out *Alignment) (alignFacts, error) {
	facts := alignFacts{symbols: map[string]string{}}
	var err error
	if facts.venue, err = s.Opts.Adapter.Snapshot(ctx); err != nil {
		return facts, err
	}
	if facts.local, err = s.AccountStore.Snapshot(ctx); err != nil {
		return facts, err
	}
	if facts.cash, err = dnum.NewFromString(facts.venue.Cash); err != nil {
		return facts, err
	}
	out.VenueCash, out.LedgerCash = facts.cash.String(), facts.local.AccountSettledCash.String()
	if foreign := foreignOrders(facts.venue, facts.local); len(foreign) > 0 {
		out.Blockers = append(out.Blockers, "open orders not placed by the robot exist on the exchange; cancel them there first: "+strings.Join(foreign, ", "))
	}
	since, err := s.AccountStore.LastReconciliationMS(ctx)
	if err != nil {
		return facts, err
	}
	scan, mismatch := alignScope(facts.venue, facts.local)
	if len(scan) > 0 && source == nil {
		out.Blockers = append(out.Blockers, "this account cannot read the exchange's order history")
	} else if len(scan) > 0 {
		if facts.fills, err = source.ExternalFills(ctx, scan, max(0, since-alignMargin.Milliseconds())); err != nil {
			out.Blockers = append(out.Blockers, FailureText(err))
		}
	}
	if facts.fills, err = s.afterBaseline(ctx, facts.fills); err != nil {
		return facts, err
	}
	// venue listings are unordered: the same facts must give the same preview
	sort.Slice(facts.fills, func(i, j int) bool {
		a, b := facts.fills[i].Events[0], facts.fills[j].Events[0]
		if a.AtMS != b.AtMS {
			return a.AtMS < b.AtMS
		}
		return facts.fills[i].ExchangeID < facts.fills[j].ExchangeID
	})
	affected := map[string]bool{}
	for _, order := range facts.fills {
		affected[order.Instrument.ID], facts.symbols[order.Instrument.ID] = true, order.Symbol
		facts.events = append(facts.events, order.Events...)
	}
	sort.SliceStable(facts.events, func(i, j int) bool { return facts.events[i].AtMS < facts.events[j].AtMS })
	for _, o := range facts.local.Orders {
		id := o.Intent.Instrument.ID
		if (mismatch[id] || affected[id]) && !store.TerminalOrder(string(o.State)) && o.State != ledger.OrderPrepared {
			out.CancelOrders = append(out.CancelOrders, o.Intent.ID)
		}
	}
	sort.Strings(out.CancelOrders)
	return facts, nil
}

// afterBaseline drops the orders whose every trade is older than the ledger's opening balance and was never booked:
// the balance it started from already holds them (the history window reaches a little before the last
// reconciliation, which can be before the start of a new ledger).
func (s *SharedAccount) afterBaseline(ctx context.Context, fills []ExternalOrderFills) ([]ExternalOrderFills, error) {
	floor, err := s.AccountStore.FinancialBaselineMS(ctx)
	if err != nil {
		return nil, err
	}
	var out []ExternalOrderFills
	for _, order := range fills {
		if slices.ContainsFunc(order.Events, func(e store.ExternalPositionEvent) bool { return e.AtMS > floor }) {
			out = append(out, order)
			continue
		}
		booked, err := s.AccountStore.EventsRecorded(ctx, order.Events)
		if err != nil {
			return nil, err
		}
		if booked {
			out = append(out, order)
		}
	}
	return out, nil
}

func foreignOrders(venue ledger.VenueSnapshot, local ledger.AccountSnapshot) []string {
	known := map[string]bool{}
	for _, o := range local.Orders {
		known[o.ExchangeID] = true
	}
	var foreign []string
	for _, o := range venue.OpenOrders {
		if !known[o.Receipt.ExchangeID] {
			foreign = append(foreign, o.Receipt.ExchangeID)
		}
	}
	sort.Strings(foreign)
	return foreign
}

// alignScope lists the instruments whose history must be read: those whose position differs or whose external
// book is open (mismatch), plus those the robot holds, where a round trip made outside changes cash only.
func alignScope(venue ledger.VenueSnapshot, local ledger.AccountSnapshot) (scan []string, mismatch map[string]bool) {
	mismatch = map[string]bool{}
	all := map[string]bool{}
	held := map[string]int64{}
	for _, p := range local.ActualPositions {
		held[p.Instrument.ID] = p.SignedSteps
		all[p.Instrument.ID] = true
		mismatch[p.Instrument.ID] = venue.Positions[p.Instrument.ID] != p.SignedSteps
	}
	for id, n := range venue.Positions {
		if n != held[id] {
			mismatch[id], all[id] = true, true
		}
	}
	for _, p := range local.ExternalPositions {
		if p.SignedSteps != 0 {
			mismatch[p.Instrument.ID], all[p.Instrument.ID] = true, true
		}
	}
	for _, lot := range local.Lots {
		all[lot.Instrument.ID] = true
	}
	for id := range all {
		scan = append(scan, id)
	}
	sort.Strings(scan)
	return scan, mismatch
}

// bookAlignment writes the alignment inside the caller's transaction and records what it did (or why it cannot)
// in out. errAlignDryRun rolls everything back.
func (s *SharedAccount) bookAlignment(ctx context.Context, facts alignFacts, now int64, out *Alignment) error {
	if err := s.AccountStore.ValidateExternalRecoveryBaseline(ctx, facts.events); err != nil {
		return err
	}
	for _, order := range facts.fills {
		applied := false
		for _, event := range order.Events {
			ok, err := s.AccountStore.ApplyExternalPosition(ctx, event)
			if err != nil {
				return err
			}
			applied = applied || ok
		}
		if applied {
			out.Orders = append(out.Orders, alignedOrder(order))
		}
	}
	reductions, err := s.reduceByExternal(ctx, facts, now, out)
	if err != nil {
		return err
	}
	if err := s.reducePending(ctx, reductions); err != nil {
		return err
	}
	if s.Opts.TakeoverStrategy != "" {
		if _, err := s.AccountStore.AutoTakeoverExternal(ctx, s.Opts.TakeoverStrategy, now); err != nil {
			return err
		}
	}
	for _, r := range reductions {
		for _, lot := range r.Lots {
			out.Lots = append(out.Lots, AlignedLot{Symbol: symbolOf(facts.symbols, r.Instrument.ID), Strategy: string(lot.Strategy), Lot: string(lot.Lot),
				Before: stepQuantity(r.Instrument, lot.Before), After: stepQuantity(r.Instrument, lot.After),
				Price: r.Instrument.AveragePrice(ledger.AbsSteps(lot.Before)-ledger.AbsSteps(lot.After), lot.Notional).String(),
				Fee:   lot.Fee.String(), RealizedPnL: lot.RealizedPnL.String()})
		}
	}
	if _, err := s.restateRounding(ctx, facts.cash, now); err != nil {
		return err
	}
	after, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	out.LedgerCash = after.AccountSettledCash.String()
	if !facts.cash.Equal(after.AccountSettledCash) {
		out.Blockers = append(out.Blockers, fmt.Sprintf("cash still differs after the external fills: ledger %s, exchange %s %s (a deposit, withdrawal, transfer or fee the order history does not explain)",
			out.LedgerCash, out.VenueCash, out.Currency))
		return errAlignDryRun
	}
	if _, err := s.AccountStore.ExplainVenueSettlement(ctx, facts.cash, facts.venue.Positions, now); err != nil {
		return err
	}
	revision, _ := json.Marshal(struct {
		Positions map[string]int64
		AtMS      int64
	}{facts.venue.Positions, now})
	if _, err := s.AccountStore.Reconcile(ctx, store.AccountReconciliation{LiftSticky: true, ID: fmt.Sprintf("operator-align/%x", sha256.Sum256(revision)),
		AccountCash: facts.cash, Positions: facts.venue.Positions, Buckets: facts.venue.Buckets, AtMS: now}); err != nil {
		out.Blockers = append(out.Blockers, FailureText(err))
		return errAlignDryRun
	}
	return nil
}

// reduceByExternal nets each open external book against the opposite strategy lots. An addition is left to the
// takeover owner when one is configured; anything else the lots cannot absorb blocks the alignment.
func (s *SharedAccount) reduceByExternal(ctx context.Context, facts alignFacts, now int64, out *Alignment) ([]store.ExternalReduction, error) {
	booked, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	var reductions []store.ExternalReduction
	for _, external := range booked.ExternalPositions {
		if external.SignedSteps == 0 {
			continue
		}
		opposite := false
		for _, lot := range booked.Lots {
			opposite = opposite || lot.Instrument.ID == external.Instrument.ID && lot.SignedSteps != 0 && lot.SignedSteps > 0 != (external.SignedSteps > 0)
		}
		if !opposite && s.Opts.TakeoverStrategy != "" {
			continue // an addition: the takeover owner adopts it
		}
		id := fmt.Sprintf("external-reduction/%s/%x", external.Instrument.ID, sha256.Sum256([]byte(fmt.Sprint(facts.events))))
		reduction, err := s.AccountStore.ReduceLotsByExternal(ctx, id, external.Instrument, now, externalSource(facts.fills, external))
		var unexplained *store.UnexplainedExternalError
		if errors.As(err, &unexplained) {
			out.Blockers = append(out.Blockers, fmt.Sprintf("the exchange holds %s of %s that does not only close the robot's positions; close it on the exchange first",
				stepQuantity(external.Instrument, unexplained.Steps), symbolOf(facts.symbols, external.Instrument.ID)))
			return nil, errAlignDryRun
		}
		if err != nil {
			return nil, err
		}
		reductions = append(reductions, reduction)
	}
	return reductions, nil
}

// externalSource names the external fills on the closing side of the quarantined book of one instrument.
func externalSource(fills []ExternalOrderFills, external ledger.VirtualLot) store.ExternalSource {
	closing := ledger.Sell
	if external.SignedSteps > 0 {
		closing = ledger.Buy
	}
	var out store.ExternalSource
	for _, order := range fills {
		for _, e := range order.Events {
			if e.Instrument.ID == external.Instrument.ID && e.Side == closing {
				out.FillAtMS = max(out.FillAtMS, e.AtMS)
				if !slices.Contains(out.OrderIDs, order.ExchangeID) {
					out.OrderIDs = append(out.OrderIDs, order.ExchangeID)
				}
			}
		}
	}
	return out
}

// reducePending brings the pending definitions of reduced lots in line with what they now hold, so that the owner
// does not restore the closed quantity: the entry's remainder and any pending exit end, and a flat lot also loses
// its protections.
func (s *SharedAccount) reducePending(ctx context.Context, reductions []store.ExternalReduction) error {
	book, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return err
	}
	changed := false
	for _, r := range reductions {
		for _, lot := range r.Lots {
			i := slices.IndexFunc(book, func(d ledger.PendingDefinition) bool {
				return d.Order.Strategy == lot.Strategy && d.Order.Lot == lot.Lot
			})
			if i < 0 {
				continue
			}
			changed = true
			od := &book[i].Order
			od.Desired, od.Exit, od.ResumeEntrySteps = lot.After, nil, 0
			od.Entry.ReservedSteps, od.Entry.VenueLimit = 0, nil
			if od.Entry.State != ledger.Filled && od.Entry.State != ledger.Canceled && od.Entry.State != ledger.Expired {
				od.Entry.State, od.Entry.FilledSteps = ledger.Canceled, ledger.AbsSteps(lot.After)
			}
			if lot.After == 0 {
				od.Canceled = true
				od.Protections, od.ProtectionLevels, od.ProtectionDone, od.ProtectionPlacement = nil, nil, nil, nil
				od.NativeExitOrders, od.NativeProtectionID, od.NativeProtectionKind, od.NativeFillPlanID = nil, "", "", ""
			}
		}
	}
	if !changed {
		return nil
	}
	checkpoint, err := store.PendingBookCheckpoint(book)
	if err != nil {
		return err
	}
	return s.AccountStore.SaveAcceptedCheckpoint(ctx, checkpoint)
}

func alignedOrder(order ExternalOrderFills) AlignedOrder {
	var steps int64
	notional, fee := dnum.Zero, dnum.Zero
	out := AlignedOrder{Symbol: order.Symbol, ExchangeID: order.ExchangeID}
	for _, e := range order.Events {
		steps += e.Steps
		notional = notional.Add(order.Instrument.Notional(e.Steps, e.Price))
		fee = fee.Add(e.Fee)
		out.Side, out.AtMS = string(e.Side), max(out.AtMS, e.AtMS)
	}
	out.Quantity, out.Fee = stepQuantity(order.Instrument, steps), fee.String()
	if steps > 0 {
		out.Price = order.Instrument.AveragePrice(steps, notional).String()
	}
	return out
}

func stepQuantity(instrument ledger.Instrument, steps int64) string {
	return dnum.NewFromInt(steps).Mul(instrument.QuantityStep).String()
}

func symbolOf(symbols map[string]string, id string) string {
	if s := symbols[id]; s != "" {
		return s
	}
	return id
}

// bookedDigest names what an alignment books: the external fills and the lot changes.
func bookedDigest(a Alignment, events []store.ExternalPositionEvent) string {
	ids := make([]string, len(events))
	for i, e := range events {
		ids[i] = e.ID
	}
	body, _ := json.Marshal([]any{ids, a.Lots})
	return fmt.Sprintf("%x", sha256.Sum256(body))
}

// alignmentDigest covers what the operator confirms: the external fills, the lot changes, the orders to cancel and
// the blockers. Cash and time stamps of the preview run are left out.
func alignmentDigest(a Alignment, events []store.ExternalPositionEvent) string {
	body, _ := json.Marshal([]any{bookedDigest(a, events), a.CancelOrders, a.Blockers})
	return fmt.Sprintf("%x", sha256.Sum256(body))
}
