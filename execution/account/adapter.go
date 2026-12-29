package account

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.uber.org/zap"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banexg/log"
)

type OwnerExecutor struct {
	Context context.Context // operation/borrower cancellation; owner admission still fences every call
	Handle  *AccountHandle
	Token   OwnerToken
	Store   *store.Store
	Adapter ledger.ExecutionAdapter
	Timeout time.Duration // zero uses a bounded 15 second operation timeout
	// Guard bounds the retry of throttled submits and the order rate of the account (submit_policy.go); nil
	// applies neither.
	Guard *SubmitGuard
	// Gate is the in-memory entry-gate state of the account (entry_gate.go); nil reads the store.
	Gate *gateCache
	// Lease is the placement lease of the bot this account trades for (lease.go); nil applies none.
	Lease *botlease.Guard
	// Leases are the leases bound for strategies of other processes (BindStrategyLeases).
	Leases *strategyLeases
	// VenueCanceled hears, inside the transaction that records it, of a resting order the venue cancelled
	// without the owner asking (a manual cancel on the exchange); nil ignores it.
	VenueCanceled func(context.Context, ledger.StoredOrder) error
}

func (e *OwnerExecutor) local(call func(context.Context) error) error {
	if e == nil || e.Handle == nil || e.Store == nil || e.Adapter == nil || e.Store.Key != e.Token.Key {
		return ErrOwnerToken
	}
	if err := e.Store.BeginOwnerOperation(); err != nil {
		return err
	}
	defer e.Store.Work.Done()
	return e.Handle.DoLocal(e.Token, func(ownerCtx context.Context) error {
		timeout := e.Timeout
		if timeout <= 0 {
			timeout = 15 * time.Second
		}
		ctx, cancel := context.WithDeadline(ownerCtx, operationDeadline(timeout, e.Context))
		defer cancel()
		if e.Context != nil {
			stop := context.AfterFunc(e.Context, cancel)
			defer stop()
			if e.Context.Err() != nil {
				cancel()
			}
		}
		return call(ctx)
	})
}

// Send claims Prepared in a committed transaction before touching the adapter.
// Sending/Unknown/CancelPending are never resubmitted by this method.
func (e *OwnerExecutor) Send(id string, nowMS int64) error {
	return e.local(func(ctx context.Context) error {
		if err := e.sendPreflight(ctx, id, nowMS); err != nil {
			return err
		}
		var order ledger.StoredOrder
		err := e.Store.Commit(ctx, func(tx *store.StoreTxn) error {
			return e.claimSend(ctx, tx, id, nowMS, &order)
		})
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(err, e.MarkUncertain(ctx, id, ledger.EventUncertain, err))
		}
		order.Intent.SubmitAtMS = nowMS
		receipt, err := e.submitWithPolicy(ctx, order)
		if err != nil {
			if persistErr := e.MarkUncertain(ctx, id, ledger.EventUncertain, err); persistErr != nil {
				return errors.Join(err, persistErr)
			}
			return err
		}
		return e.acknowledge(ctx, id, receipt)
	})
}

// sendPreflight is the read-only phase before the send claim: order-rate admission, instrument trading time,
// adapter capabilities and the plan reservation check.
func (e *OwnerExecutor) sendPreflight(ctx context.Context, id string, nowMS int64) error {
	preview, err := e.Store.Order(ctx, id)
	if err != nil {
		return err
	}
	if preview.State == ledger.OrderPrepared {
		if err := e.leaseRefusal(preview.Intent); err != nil {
			return err
		}
		// the order-rate guard counts every first send; a halted account sends nothing
		if err := e.Guard.AdmitNow(); err != nil {
			return err
		}
	}
	if err := preview.Intent.Instrument.CheckExecutionTime(nowMS); err != nil {
		return err
	}
	if preview.Intent.PostOnly && !e.Adapter.Capabilities().PostOnly {
		return errors.New("execution: adapter does not prove post-only support")
	}
	if preview.Intent.Conditional != nil {
		if err := ledger.NativeConditionalSupport(e.Adapter, *preview.Intent.Conditional); err != nil {
			return err
		}
	}
	if preview.Intent.Risk != nil {
		plan, err := e.Store.Plan(ctx, preview.Intent.PlanID)
		if err != nil {
			return err
		}
		snapshot, err := e.Store.Snapshot(ctx)
		if err != nil {
			return err
		}
		if err := ValidatePlanReservation(snapshot, plan, *preview.Intent.Risk, nowMS); err != nil {
			return err
		}
	}
	return nil
}

// claimSend is the committed transaction of the send claim: it re-validates the prepared order against the
// current plan, prerequisites and account state, records the attempt and moves the order to Sending.
func (e *OwnerExecutor) claimSend(ctx context.Context, tx *store.StoreTxn, id string, nowMS int64, claimed *ledger.StoredOrder) error {
	order, err := e.Store.ReadOrder(ctx, tx, id)
	*claimed = order
	if err != nil {
		return err
	}
	if order.State != ledger.OrderPrepared {
		return errors.New("execution: order is not prepared for first send")
	}
	if err := e.checkAllocationsEligible(tx, &order, nowMS); err != nil {
		return err
	}
	if err := e.checkPlanCurrent(ctx, tx, &order, nowMS); err != nil {
		return err
	}
	if err := e.checkSendPrerequisites(ctx, tx, &order); err != nil {
		return err
	}
	if err := checkSendAccountState(tx); err != nil {
		return err
	}
	order.Attempt++
	order.Generation = e.Token.Generation
	*claimed = order
	if err := tx.Repo.SetOrderAttempt(id, order.Attempt, fmt.Sprint(order.Generation)); err != nil {
		return err
	}
	if err := e.Store.RecordOrderAttempt(tx, ledger.OrderAttempt{OrderID: id, Number: order.Attempt, Kind: ledger.SubmitAttempt, Generation: order.Generation, AtMS: nowMS, Phase: ledger.AttemptStarted, Result: "Sending"}); err != nil {
		return err
	}
	_, err = e.Store.MoveOrder(tx, id, order.State, ledger.EventSend, ledger.OrderFacts{})
	return err
}

// checkAllocationsEligible verifies every contributor allocation is still eligible at the send time.
func (e *OwnerExecutor) checkAllocationsEligible(tx *store.StoreTxn, order *ledger.StoredOrder, nowMS int64) error {
	for _, allocation := range order.Intent.Allocations {
		body, err := tx.Repo.IntentRuntime(string(allocation.IntentID))
		if err != nil {
			return err
		}
		var intent ledger.EligibleIntent
		if err := json.Unmarshal([]byte(body), &intent); err != nil {
			return err
		}
		available, err := intent.AvailableForSubmission(order.Intent.Observation.Price, nowMS, order.Intent.Observation.Bar)
		if err != nil || available < allocation.Steps-order.AllocationFilled[allocation.ID] {
			return errors.Join(errors.New("execution: contributor condition expired or no longer eligible at send"), err)
		}
	}
	return nil
}

// checkPlanCurrent verifies the plan and observation of the order are live and not superseded, and that its
// native conditional send is valid inside the claim transaction.
func (e *OwnerExecutor) checkPlanCurrent(ctx context.Context, tx *store.StoreTxn, order *ledger.StoredOrder, nowMS int64) error {
	planBody, err := tx.Repo.Plan(order.Intent.PlanID)
	if err != nil {
		return err
	}
	var plan ledger.Plan
	if err := json.Unmarshal([]byte(planBody), &plan); err != nil {
		return err
	}
	latest, err := tx.Repo.PlanSequence()
	if err != nil {
		return err
	}
	if nowMS < plan.DecisionMS || nowMS >= plan.ExpiresMS || order.Intent.Observation.ValidUntilMS <= nowMS || plan.Sequence != latest {
		return errors.New("execution: prepared intent/observation expired or superseded")
	}
	return e.Store.ValidateConditionalSend(context.WithValue(ctx, store.StoreTxContextKey{}, store.ScopedStoreTx{Store: e.Store, Tx: tx}), order.Intent, plan)
}

// checkSendPrerequisites verifies the preceding legs are filled and a reduce-only leg really reduces.
func (e *OwnerExecutor) checkSendPrerequisites(ctx context.Context, tx *store.StoreTxn, order *ledger.StoredOrder) error {
	for _, prerequisite := range order.Intent.RequiresFilled {
		prior, err := e.Store.ReadOrder(ctx, tx, prerequisite)
		if err != nil {
			return err
		}
		if prior.State != ledger.OrderFilled {
			return errors.New("execution: preceding decrease leg is not fully filled")
		}
	}
	if order.Intent.ReduceOnly {
		actual, err := e.Store.ActualPosition(tx, order.Intent.Instrument)
		if err != nil {
			return err
		}
		if actual.SignedSteps == 0 || order.Intent.Side == ledger.Buy && actual.SignedSteps > 0 || order.Intent.Side == ledger.Sell && actual.SignedSteps < 0 || order.Intent.Steps > ledger.AbsSteps(actual.SignedSteps) {
			return errors.New("execution: reduce-only leg does not decrease actual net")
		}
	}
	return nil
}

// checkSendAccountState refuses an ordinary submission of a frozen account or one with uncertain orders.
func checkSendAccountState(tx *store.StoreTxn) error {
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil {
		return err
	}
	if frozen {
		return errors.New("execution: frozen account cannot submit")
	}
	uncertain, err := tx.Repo.CountUncertainOrders()
	if err != nil {
		return err
	}
	if uncertain > 0 {
		return errors.New("execution: uncertain order blocks ordinary submission")
	}
	return nil
}

func (e *OwnerExecutor) MarkUncertain(ctx context.Context, id string, ev ledger.OrderEvent, cause error) error {
	// Recording unresolved sends survives owner context cancellation. No network
	// call occurs here; shutdown joins this local final persistence.
	return e.Store.Commit(detachedPersist(ctx), func(tx *store.StoreTxn) error {
		if _, err := e.Store.TransitionOrder(tx, id, ev, ledger.OrderFacts{}); err != nil {
			return err
		}
		return e.Store.RecordAttemptResult(tx, id, -1, cause.Error())
	})
}

// submitWithPolicy sends the order to the adapter under the submit policy (submit_policy.go): a throttled answer is
// repeated with bounded exponential backoff and jitter (the venue created nothing, the client order id is the
// same); when the attempts or the total time are used up the order ends as a refusal with RejectVenueThrottled.
// Every other error is returned unchanged: the outcome is unknown and the order is never sent again.
func (e *OwnerExecutor) submitWithPolicy(ctx context.Context, order ledger.StoredOrder) (ledger.SubmitReceipt, error) {
	var spent time.Duration
	for sends := 1; ; sends++ {
		// the one place an order reaches a venue: the lease is judged again before every send, resends included
		if err := e.leaseRefusal(order.Intent); err != nil {
			log.Warn("execution: order not sent", zap.String("order", order.Intent.ID), zap.Error(err))
			return ledger.SubmitReceipt{Rejected: true, Reason: RejectEntriesClosed}, nil
		}
		receipt, err := e.Adapter.Submit(ctx, order.Intent, order.ClientID)
		var throttled *SubmitThrottled
		if err == nil || !errors.As(err, &throttled) {
			return receipt, err
		}
		wait, again := e.Guard.throttleBudget(sends, spent, throttled.RetryAfter)
		if !again {
			return ledger.SubmitReceipt{Rejected: true, Reason: RejectVenueThrottled}, nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ledger.SubmitReceipt{}, errors.Join(err, ctx.Err())
		case <-timer.C:
		}
		spent += wait
		if gerr := e.Guard.AdmitNow(); gerr != nil {
			// the guard tripped while backing off: the order was never created, it ends refused
			return ledger.SubmitReceipt{Rejected: true, Reason: RejectVenueThrottled}, nil
		}
	}
}

func (e *OwnerExecutor) acknowledge(ctx context.Context, id string, receipt ledger.SubmitReceipt) error {
	// the venue already answered: persisting the outcome survives cancellation of the operation context
	ctx = detachedPersist(ctx)
	previous, err := e.Store.Order(ctx, id)
	if err != nil {
		return err
	}
	fail := func(cause error) error {
		if store.TerminalOrder(string(previous.State)) {
			return cause
		}
		return errors.Join(cause, e.MarkUncertain(ctx, id, ledger.EventUncertain, cause))
	}
	if !receipt.Rejected && !ledger.CanonicalID(receipt.ExchangeID) {
		cause := errors.New("execution: acknowledgement lacks exchange identity")
		return fail(cause)
	}
	err = e.Store.Atomically(ctx, func(ctx context.Context) error {
		if err := e.Store.Commit(ctx, func(tx *store.StoreTxn) error {
			order, err := e.Store.ReadOrder(ctx, tx, id)
			if err != nil {
				return err
			}
			state, _, err := ledger.OrderStep(order.State, ledger.EventAck, ledger.OrderFacts{Filled: order.FilledSteps, Total: order.Intent.Steps, Rejected: receipt.Rejected})
			if err != nil {
				return err
			}
			if order.State == state && order.ExchangeID == receipt.ExchangeID {
				return nil
			}
			if err := tx.Repo.SetOrderExchangeID(id, receipt.ExchangeID); err != nil {
				return err
			}
			if err := e.Store.SetOrderState(tx, id, state); err != nil {
				return err
			}
			result := string(state)
			if state == ledger.OrderRejected && receipt.Reason != "" {
				result += ":" + receipt.Reason
			}
			return e.Store.RecordAttemptResult(tx, id, order.Attempt, result)
		}); err != nil {
			return err
		}
		for _, fill := range receipt.Fills {
			if fill.OrderID != id {
				return errors.New("execution: acknowledgement contains foreign order fill")
			}
		}
		_, err := e.Store.ApplyFills(ctx, receipt.Fills)
		return err
	})
	if err != nil {
		return fail(err)
	}
	return nil
}

// Recover first persists Sending as Unknown, then queries the stable client ID.
// Unsupported/inconclusive queries retain uncertainty. Authoritative absence
// closes a zero-fill intent as Rejected; known fills require retained history.
// Retry requires a new reviewed plan/intent.
func (e *OwnerExecutor) Recover(id string) error {
	return e.local(func(ctx context.Context) error {
		order, err := e.Store.Order(ctx, id)
		if err != nil {
			return err
		}
		// A durable zero-fill rejection without a venue identity proves no
		// order was created (explicit submit refusal or authoritative absence).
		if order.State == ledger.OrderPrepared {
			return nil
		}
		if order.FilledSteps == 0 && order.ExchangeID == "" && (order.State == ledger.OrderRejected || store.TerminalOrder(string(order.State)) && order.Attempt == 0) {
			return nil
		}
		if order.State == ledger.OrderSending {
			if err := e.MarkUncertain(ctx, id, ledger.EventUncertain, errors.New("execution: interrupted send")); err != nil {
				return err
			}
			order.State = ledger.OrderUnknown
		}
		caps := e.Adapter.Capabilities()
		if !caps.QueryClientID && order.ExchangeID == "" {
			return errors.New("execution: adapter cannot query unresolved client identity")
		}
		result, err := e.Adapter.Query(ctx, order.ClientID, order.ExchangeID)
		if err != nil {
			return err
		}
		for n := range result.Receipt.Fills {
			if result.Receipt.Fills[n].Cumulative && result.Authoritative {
				result.Receipt.Fills[n].AuthoritativeSnapshot = true
			}
		}
		if !result.Found {
			if !result.Authoritative || !caps.AuthoritativeNotFound {
				return errors.New("execution: temporary/inconclusive order absence")
			}
			if order.FilledSteps > 0 || store.TerminalOrder(string(order.State)) && order.State != ledger.OrderRejected {
				return errors.New("execution: terminal order history absent; recovery completeness unproven")
			}
			if order.State == ledger.OrderRejected {
				return nil // repeated authoritative absence preserves the rejection
			}
			return e.Store.Commit(detachedPersist(ctx), func(tx *store.StoreTxn) error {
				_, err := e.Store.MoveOrder(tx, id, order.State, ledger.EventAbsent, ledger.OrderFacts{})
				return err
			})
		}
		if !result.Complete {
			return errors.New("execution: query identity found but fill snapshot is incomplete")
		}
		if store.TerminalOrder(string(order.State)) && (!result.Authoritative || order.ExchangeID != "" && result.Receipt.ExchangeID != order.ExchangeID || order.FilledSteps > 0 && len(result.Receipt.Fills) == 0) {
			return errors.New("execution: terminal recovery requires authoritative matching fill history")
		}
		if err := e.acknowledge(ctx, id, result.Receipt); err != nil {
			return err
		}
		current, err := e.Store.Order(ctx, id)
		if err != nil {
			return err
		}
		if current.State == ledger.OrderFilled {
			return nil
		}
		if result.Canceled {
			return e.recordCanceled(ctx, order, current)
		}
		if order.State == ledger.OrderCancelPending {
			return e.Store.Commit(detachedPersist(ctx), func(tx *store.StoreTxn) error {
				_, err := e.Store.TransitionOrder(tx, id, ledger.EventRepending, ledger.OrderFacts{})
				return err
			})
		}
		return nil
	})
}

// ApplyTrade handles a streamed incremental trade after recovery has switched
// an order to cumulative snapshots. Such trades only wake an authoritative
// order query; persisting the query's quantity/cost/fee highwaters prevents the
// same historical trade from being credited twice. Periodic Recover handles
// eventual query visibility when a venue snapshot temporarily trails a trade.
// recordCanceled records the final cancellation a query proved. before is the order as the recovery found it:
// an acknowledged order nobody asked to cancel was cancelled on the venue, and VenueCanceled hears of it in the
// same transaction. "Asked" is the durable cancel attempt, written before the venue is called: a crash between
// the venue's confirmation and its recording cannot turn the robot's own cancel into an external one.
func (e *OwnerExecutor) recordCanceled(ctx context.Context, before, current ledger.StoredOrder) error {
	unasked := before.State == ledger.OrderAcknowledged || before.State == ledger.OrderPartial
	if unasked {
		attempts, err := e.Store.OrderAttempts(ctx, before.Intent.ID)
		if err != nil {
			return err
		}
		unasked = !slices.ContainsFunc(attempts, func(a ledger.OrderAttempt) bool { return a.Kind == ledger.CancelAttempt })
	}
	return e.Store.Atomically(detachedPersist(ctx), func(ctx context.Context) error {
		if err := e.Store.Commit(ctx, func(tx *store.StoreTxn) error {
			if _, err := e.Store.TransitionOrder(tx, before.Intent.ID, ledger.EventCanceled, ledger.OrderFacts{}); err != nil {
				return err
			}
			return e.Store.RecordAttemptResult(tx, before.Intent.ID, -1, string(ledger.OrderCanceled))
		}); err != nil {
			return err
		}
		if !unasked || e.VenueCanceled == nil {
			return nil
		}
		return e.VenueCanceled(ctx, current)
	})
}

func (e *OwnerExecutor) ApplyTrade(report ledger.FillReport) error {
	return e.local(func(ctx context.Context) error {
		var mode string
		if err := e.Store.ReadRecord(ctx, func(tx *store.StoreTxn) error {
			var err error
			mode, err = tx.Repo.OrderReportMode(report.OrderID)
			return err
		}); err != nil {
			return err
		}
		if mode != "cumulative" || report.Cumulative {
			_, err := e.Store.ApplyFill(ctx, report)
			return err
		}
		order, err := e.Store.Order(ctx, report.OrderID)
		if err != nil {
			return err
		}
		result, err := e.Adapter.Query(ctx, order.ClientID, order.ExchangeID)
		if err != nil {
			return err
		}
		if !result.Found || !result.Authoritative || !result.Complete {
			return errors.New("execution: streamed trade requires authoritative cumulative normalization")
		}
		if len(result.Receipt.Fills) == 0 {
			return errors.New("execution: cumulative query lacks quantity/cost/fee snapshot")
		}
		fills := make([]ledger.FillReport, 0, len(result.Receipt.Fills))
		for _, fill := range result.Receipt.Fills {
			if !fill.Cumulative || fill.OrderID != report.OrderID || !fill.Cost.IsPositive() {
				return errors.New("execution: invalid cumulative normalization receipt")
			}
			fill.AuthoritativeSnapshot = true
			fills = append(fills, fill)
		}
		_, err = e.Store.ApplyFills(ctx, fills)
		return err
	})
}

// ApplyTrades handles the streamed trades the owner received in one step: consecutive trades that need no
// venue query commit as ONE group transaction (Store.ApplyFills); a trade that requires cumulative
// normalization first flushes the group and then takes the ApplyTrade path. Nothing is sent from here, so a
// group never spans a send. The order of the reports is the order of application.
func (e *OwnerExecutor) ApplyTrades(reports []ledger.FillReport) error {
	switch len(reports) {
	case 0:
		return nil
	case 1:
		return e.ApplyTrade(reports[0])
	}
	var group []ledger.FillReport
	flush := func() error {
		if len(group) == 0 {
			return nil
		}
		batch := group
		group = nil
		return e.local(func(ctx context.Context) error {
			_, err := e.Store.ApplyFills(ctx, batch)
			return err
		})
	}
	// mode tracks the report mode each order will have once the pending group applies.
	mode := make(map[string]string)
	for _, report := range reports {
		known, ok := mode[report.OrderID]
		if !ok {
			err := e.local(func(ctx context.Context) error {
				return e.Store.ReadRecord(ctx, func(tx *store.StoreTxn) error {
					var err error
					known, err = tx.Repo.OrderReportMode(report.OrderID)
					return err
				})
			})
			if err != nil {
				return errors.Join(err, flush())
			}
		}
		if known == "cumulative" && !report.Cumulative {
			if err := flush(); err != nil {
				return err
			}
			if err := e.ApplyTrade(report); err != nil {
				return err
			}
			delete(mode, report.OrderID)
			continue
		}
		if report.Cumulative {
			known = "cumulative"
		} else if known == "" {
			known = "incremental"
		}
		mode[report.OrderID] = known
		group = append(group, report)
	}
	return flush()
}

func (e *OwnerExecutor) Cancel(id string, nowMS int64) error {
	return e.local(func(ctx context.Context) error {
		// a superseded process sends nothing, cancels included: the orders belong to the current placement
		if e.Lease.Superseded() {
			return botlease.ErrSuperseded
		}
		var order ledger.StoredOrder
		err := e.Store.Commit(ctx, func(tx *store.StoreTxn) error {
			var err error
			order, err = e.Store.ReadOrder(ctx, tx, id)
			if err != nil {
				return err
			}
			if order.State == ledger.OrderPrepared {
				_, err := e.Store.MoveOrder(tx, id, order.State, ledger.EventCancelLocal, ledger.OrderFacts{})
				return err
			}
			if order.State == ledger.OrderFilled || order.State == ledger.OrderCanceled || order.State == ledger.OrderRejected {
				return nil
			}
			// CancelPending with a venue identity is a retry: an earlier cancel was
			// not confirmed and Recover keeps a still-open order in that state.
			if order.State == ledger.OrderUnknown || order.State == ledger.OrderSending || order.ExchangeID == "" {
				return errors.New("execution: query uncertain order before cancellation")
			}
			order.Attempt++
			if err := tx.Repo.SetOrderAttempt(id, order.Attempt, fmt.Sprint(e.Token.Generation)); err != nil {
				return err
			}
			if err := e.Store.RecordOrderAttempt(tx, ledger.OrderAttempt{OrderID: id, Number: order.Attempt, Kind: ledger.CancelAttempt, Generation: e.Token.Generation, AtMS: nowMS, Phase: ledger.AttemptStarted, Result: "CancelPending"}); err != nil {
				return err
			}
			_, err = e.Store.MoveOrder(tx, id, order.State, ledger.EventCancelAsk, ledger.OrderFacts{})
			return err
		})
		if err != nil {
			return err
		}
		if order.State == ledger.OrderPrepared || order.State == ledger.OrderFilled || order.State == ledger.OrderCanceled || order.State == ledger.OrderRejected {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(err, e.MarkUncertain(ctx, id, ledger.EventRepending, err))
		}
		confirmed, err := e.Adapter.Cancel(ctx, order.ExchangeID)
		if err != nil {
			return errors.Join(err, e.MarkUncertain(ctx, id, ledger.EventRepending, err))
		}
		if !confirmed {
			return nil
		}
		result, err := e.Adapter.Query(ctx, order.ClientID, order.ExchangeID)
		if err != nil {
			return errors.Join(err, e.MarkUncertain(ctx, id, ledger.EventRepending, err))
		}
		if !result.Found || !result.Authoritative || !result.Complete || result.Receipt.ExchangeID != order.ExchangeID || (order.FilledSteps > 0 && len(result.Receipt.Fills) == 0) {
			cause := errors.New("execution: cancellation requires complete authoritative final fill snapshot")
			return errors.Join(cause, e.MarkUncertain(ctx, id, ledger.EventRepending, cause))
		}
		for n := range result.Receipt.Fills {
			if result.Receipt.Fills[n].Cumulative {
				result.Receipt.Fills[n].AuthoritativeSnapshot = true
			}
		}
		if err := e.acknowledge(ctx, id, result.Receipt); err != nil {
			return errors.Join(err, e.MarkUncertain(ctx, id, ledger.EventRepending, err))
		}
		current, err := e.Store.Order(detachedPersist(ctx), id)
		if err != nil {
			return err
		}
		if current.State == ledger.OrderFilled {
			return nil
		}
		if !result.Canceled {
			cause := errors.New("execution: final cancellation state not confirmed")
			return errors.Join(cause, e.MarkUncertain(ctx, id, ledger.EventRepending, cause))
		}
		return e.Store.Commit(detachedPersist(ctx), func(tx *store.StoreTxn) error {
			if _, err := e.Store.TransitionOrder(tx, id, ledger.EventCanceled, ledger.OrderFacts{}); err != nil {
				return err
			}
			return e.Store.RecordAttemptResult(tx, id, -1, string(ledger.OrderCanceled))
		})
	})
}

// LateFees is what an adapter's unread order fees may take from the venue's cash before the ledger knows.
type LateFees struct {
	Allowance dnum.Dec
	Orders    int
	SinceMS   int64 // when the oldest of those fills was listed
}

// LateFeeReporter is an adapter of a venue that states fees after the fill.
type LateFeeReporter interface {
	LateFees(context.Context) LateFees
}

// FeeCompleter is an adapter whose order snapshots may lack a fee that arrives later, on the fills: CompleteFees
// returns the corrections read since (cumulative reports without new quantity).
type FeeCompleter interface {
	CompleteFees(context.Context) ([]ledger.FillReport, error)
	// FeesOutstanding reports a fee listed recently and not booked yet: venue cash may differ by it.
	FeesOutstanding(context.Context) bool
}

// CompleteFees books the fee corrections the adapter has read. It never holds up an order: the orders concerned
// are booked already.
func (e *OwnerExecutor) CompleteFees() error {
	completer, ok := e.Adapter.(FeeCompleter)
	if !ok {
		return nil
	}
	return e.local(func(ctx context.Context) error {
		reports, err := completer.CompleteFees(ctx)
		for _, report := range reports {
			_, applyErr := e.Store.ApplyFill(ctx, report)
			err = errors.Join(err, applyErr)
		}
		return err
	})
}

func (e *OwnerExecutor) ApplyFill(report ledger.FillReport) error {
	return e.local(func(ctx context.Context) error { _, err := e.Store.ApplyFill(ctx, report); return err })
}

// detachedPersist returns a context that keeps ctx's values but not its cancellation. It is the single
// place the account package detaches: writes that record the outcome of a send the venue already
// answered, an idempotent risk freeze, or a halt trip must complete even when the operation or owner
// context ends meanwhile (persist-before-send / fail-closed), and none of them issues network calls.
func detachedPersist(ctx context.Context) context.Context {
	return context.WithoutCancel(ctx)
}
