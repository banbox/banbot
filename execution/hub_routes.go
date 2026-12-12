package execution

import (
	"context"

	"github.com/banbox/banbot/internal/lifecycle"
)

// Every Hub command, declared once. The request of an account command is its Account plus the command's own
// payload; hubAccountCmd[T] is that shape, each T a distinct request type. Adding a command is one entry here
// (plus its row in hubRouteTable and a typed HubClient method).

type hubAccountReq struct{ Account AccountKey }

type hubAccountCmd[T any] struct {
	Account AccountKey
	Command T
}

type hubStrategyReq struct {
	Account  AccountKey
	Strategy StrategyID
}

type hubInstrumentReq struct {
	Account    AccountKey
	Instrument string
}

type hubLimitPriceReq struct {
	Account    AccountKey
	Instrument string
	Side       OrderSide
	Seconds    int
}

type hubSettledReq struct {
	Account    AccountKey
	Instrument Instrument
	Option     bool
}

type hubThroughReq struct {
	Account AccountKey
	Through int64
}

type hubEventsReq struct {
	Account    AccountKey
	Projection string
	Limit      int
}

type hubAdvanceReq struct {
	Account    AccountKey
	Projection string
	Through    int64
}

type hubResetHaltReq struct {
	Account AccountKey
	By      string
}

type hubAdmissionReq struct {
	Account    AccountKey
	Registrant string
	Policy     AdmissionPolicy
}

type hubSettleStateReq struct {
	Account AccountKey
	Version int
}

type hubRebalanceReq struct {
	Account AccountKey
	Plan    StrategyRebalance
	NowMS   int64
}

// hubPolicyResumeReply is ResumePolicy's receipt and whether the plan was found.
type hubPolicyResumeReply struct {
	Receipt PolicyReceipt
	Found   bool
}

// hubLifecycleReply is the account's lifecycle snapshot, nil before the account is up.
type hubLifecycleReply struct{ Snapshot *lifecycle.Snapshot }

func (r PolicyReceipt) hubSendFailed(err error) bool {
	return r.SendError != nil || err != nil && r.Accepted
}

func (r hubPolicyResumeReply) hubSendFailed(err error) bool { return r.Receipt.hubSendFailed(err) }

func (r HubTargetRecovery) hubSendFailed(err error) bool { return err != nil && r.Found }

var (
	routeWriterLease = newHubRoute("writer-lease", func(ctx context.Context, h *Hub, r hubStrategyReq) (HubWriterLease, error) {
		return h.WriterLease(ctx, r.Account, r.Strategy)
	})
	routeRegister = newHubRoute("register", func(ctx context.Context, h *Hub, r HubAccountRegistration) (hubNone, error) {
		return hubNone{}, h.Register(ctx, r)
	})
	routeRegisterContributor = newHubRoute("register-contributor", func(ctx context.Context, h *Hub, r hubAccountCmd[HubContributorRegistration]) (hubNone, error) {
		return hubNone{}, h.RegisterContributor(ctx, r.Account, r.Command)
	})
	routeSnapshot = newHubRoute("snapshot", func(ctx context.Context, h *Hub, r hubAccountReq) (AccountSnapshot, error) {
		return h.Snapshot(ctx, r.Account)
	})
	routeRecoveryStatus = newHubRoute("recovery_status", func(ctx context.Context, h *Hub, _ hubNone) ([]HubRecoveryStatus, error) {
		return h.RecoveryStatuses(ctx)
	})
	routeDashboardStatus = newHubRoute("dashboard-status", func(ctx context.Context, h *Hub, r hubThroughReq) (DashboardAccountStatus, error) {
		return h.DashboardStatus(ctx, r.Account, r.Through)
	})
	routeDashboardTargets = newHubRoute("dashboard-targets", func(ctx context.Context, h *Hub, r hubAccountReq) (*DashboardTargetPlan, error) {
		return h.DashboardTargets(ctx, r.Account)
	})
	routeLifecycle = newHubRoute("lifecycle", func(_ context.Context, h *Hub, r hubAccountReq) (hubLifecycleReply, error) {
		return hubLifecycleReply{Snapshot: h.lifecycleSnapshot(r.Account)}, nil
	})
	routeSetLossStop = newHubRoute("set-loss-stop", func(ctx context.Context, h *Hub, r hubAccountCmd[LossStopPolicy]) (hubNone, error) {
		return hubNone{}, h.SetLossStopPolicy(ctx, r.Account, r.Command)
	})
	routeOrderHalt = newHubRoute("order-halt", func(ctx context.Context, h *Hub, r hubAccountReq) (OrderHalt, error) {
		return h.OrderHaltStatus(ctx, r.Account)
	})
	routeResetOrderHalt = newHubRoute("reset-order-halt", func(ctx context.Context, h *Hub, r hubResetHaltReq) (hubNone, error) {
		return hubNone{}, h.ResetOrderHalt(ctx, r.Account, r.By)
	})
	routeLossStop = newHubRoute("loss-stop", func(ctx context.Context, h *Hub, r hubAccountReq) (LossStopStatus, error) {
		return h.LossStopStatus(ctx, r.Account)
	})
	routeSetAdmission = newHubRoute("set-admission", func(ctx context.Context, h *Hub, r hubAdmissionReq) (hubNone, error) {
		return hubNone{}, h.SetAdmissionPolicy(ctx, r.Account, r.Registrant, r.Policy)
	})
	routeAdmission = newHubRoute("admission", func(ctx context.Context, h *Hub, r hubAccountReq) (AdmissionStatus, error) {
		return h.AdmissionStatus(ctx, r.Account)
	})
	routeOrderReopen = newHubRoute("order-reopen", func(ctx context.Context, h *Hub, r hubAccountCmd[OrderReopen]) (bool, error) {
		return h.ReopenRejectedOrder(ctx, r.Account, r.Command)
	})
	routeAccountRisk = newHubRoute("account-risk", func(ctx context.Context, h *Hub, r hubAccountReq) (PortfolioRisk, error) {
		return h.AccountRisk(ctx, r.Account)
	})
	routeStrategyTotals = newHubRoute("strategy-totals", func(ctx context.Context, h *Hub, r hubStrategyReq) (StrategyTotals, error) {
		return h.StrategyTotals(ctx, r.Account, r.Strategy)
	})
	routeVisibleQuote = newHubRoute("visible-quote", func(ctx context.Context, h *Hub, r hubInstrumentReq) (VisibleQuote, error) {
		return h.VisibleQuote(ctx, r.Account, r.Instrument)
	})
	routeDefaultLimitPrice = newHubRoute("default-limit-price", func(ctx context.Context, h *Hub, r hubLimitPriceReq) (float64, error) {
		return h.DefaultLimitPrice(ctx, r.Account, r.Instrument, r.Side, r.Seconds)
	})
	routeInstrumentSettled = newHubRoute("instrument-settled", func(ctx context.Context, h *Hub, r hubSettledReq) (bool, error) {
		return h.InstrumentSettled(ctx, r.Account, r.Instrument, r.Option)
	})
	routeSettleEvent = newHubRoute("settle-event", func(ctx context.Context, h *Hub, r hubAccountCmd[SettleEnvelope]) (SettleOutcome, error) {
		return h.ApplySettleEvent(ctx, r.Account, r.Command)
	}).withUnsupported(ErrSettleUnsupported)
	routeSettleState = newHubRoute("settle-state", func(ctx context.Context, h *Hub, r hubSettleStateReq) (SettleStateReply, error) {
		state, err := h.SettleState(ctx, r.Account, r.Version)
		return SettleStateReply{Version: SettleProtocolVersion, State: state}, err
	}).withUnsupported(ErrSettleUnsupported)
	routeSettleStatus = newHubRoute("settle-status", func(ctx context.Context, h *Hub, r hubAccountReq) (SettleStatus, error) {
		return h.SettleStatus(ctx, r.Account)
	}).withUnsupported(ErrSettleUnsupported)
	routeRebalance = newHubRoute("rebalance", func(ctx context.Context, h *Hub, r hubRebalanceReq) (hubNone, error) {
		return hubNone{}, h.RebalanceStrategy(ctx, r.Account, r.Plan, r.NowMS)
	})
	routeTargetResume = newHubRoute("target-resume", func(ctx context.Context, h *Hub, r hubAccountCmd[HubTargetResume]) (HubTargetRecovery, error) {
		return h.ResumeStrategyTarget(ctx, r.Account, r.Command)
	})
	routeEvents = newHubRoute("events", func(ctx context.Context, h *Hub, r hubEventsReq) ([]CommittedEvent, error) {
		return h.ProjectionEvents(ctx, r.Account, r.Projection, r.Limit)
	})
	routeAdvance = newHubRoute("advance", func(ctx context.Context, h *Hub, r hubAdvanceReq) (hubNone, error) {
		return hubNone{}, h.AdvanceProjection(ctx, r.Account, r.Projection, r.Through)
	})
	routeFeed = newHubRoute("feed", func(ctx context.Context, h *Hub, r hubAccountCmd[PendingFeedObservation]) (bool, error) {
		return h.ObservePendingFeed(ctx, r.Account, r.Command)
	})
	routePendingCommand = newHubRoute("pending-command", func(ctx context.Context, h *Hub, r hubAccountCmd[PendingCommand]) (int64, error) {
		return h.ApplyPendingCommand(ctx, r.Account, r.Command)
	}).withEntryRejections(func(r hubAccountCmd[PendingCommand]) bool { return r.Command.Action == PendingCreate })
	routePendingOrders = newHubRoute("pending-orders", func(ctx context.Context, h *Hub, r hubAccountReq) ([]PendingDefinition, error) {
		return h.PendingOrders(ctx, r.Account)
	})
	routeTSProjection = newHubRoute("ts-projection", func(ctx context.Context, h *Hub, r hubAccountCmd[TimeSeriesProjectionRequest]) (TimeSeriesProjectionPage, error) {
		return h.TimeSeriesProjection(ctx, r.Account, r.Command)
	})
	routeTSTakeoverBind = newHubRoute("ts-takeover-bind", func(ctx context.Context, h *Hub, r hubAccountCmd[TimeSeriesTakeoverBinding]) (hubNone, error) {
		return hubNone{}, h.BindTimeSeriesTakeover(ctx, r.Account, r.Command)
	})
	routeTSExit = newHubRoute("ts-exit", func(ctx context.Context, h *Hub, r hubAccountCmd[TimeSeriesExitCommand]) ([]TimeSeriesExitResult, error) {
		return h.ApplyTimeSeriesExit(ctx, r.Account, r.Command)
	})
	routeClaimWriter = newHubRoute("claim-writer", func(ctx context.Context, h *Hub, r hubAccountCmd[StrategyWriterClaim]) (StrategyWriterLease, error) {
		return h.ClaimStrategyWriter(ctx, r.Account, r.Command)
	})
	routePolicyAccept = newHubRoute("policy-accept", func(ctx context.Context, h *Hub, r hubAccountCmd[PolicyAcceptance]) (PolicyReceipt, error) {
		return h.AcceptPolicyBatch(ctx, r.Account, r.Command)
	})
	routePolicyEvidence = newHubRoute("policy-evidence", func(ctx context.Context, h *Hub, r hubStrategyReq) (PolicyEvidence, error) {
		return h.PolicyEvidence(ctx, r.Account, r.Strategy)
	})
	routePolicyCancelEntries = newHubRoute("policy-cancel-entries", func(ctx context.Context, h *Hub, r hubAccountCmd[HubPolicyEntriesCancel]) (hubNone, error) {
		return hubNone{}, h.CancelPolicyEntries(ctx, r.Account, r.Command)
	})
	routePolicyResume = newHubRoute("policy-resume", func(ctx context.Context, h *Hub, r hubAccountCmd[HubPolicyResume]) (hubPolicyResumeReply, error) {
		receipt, found, err := h.ResumePolicy(ctx, r.Account, r.Command)
		return hubPolicyResumeReply{Receipt: receipt, Found: found}, err
	})
)

// hubRouteTable is the socket server's dispatch table: every route above, by wire name.
func hubRouteTable() map[string]hubEndpoint {
	table := map[string]hubEndpoint{}
	for _, e := range []hubEndpoint{
		routeWriterLease.endpoint(), routeRegister.endpoint(), routeRegisterContributor.endpoint(), routeSnapshot.endpoint(),
		routeRecoveryStatus.endpoint(), routeDashboardStatus.endpoint(), routeDashboardTargets.endpoint(), routeLifecycle.endpoint(),
		routeSetLossStop.endpoint(), routeOrderHalt.endpoint(), routeResetOrderHalt.endpoint(), routeLossStop.endpoint(), routeOrderReopen.endpoint(),
		routeSetAdmission.endpoint(), routeAdmission.endpoint(), routeAccountRisk.endpoint(), routeStrategyTotals.endpoint(),
		routeVisibleQuote.endpoint(), routeDefaultLimitPrice.endpoint(), routeInstrumentSettled.endpoint(), routeSettleEvent.endpoint(),
		routeSettleState.endpoint(), routeSettleStatus.endpoint(), routeRebalance.endpoint(), routeTargetResume.endpoint(),
		routeEvents.endpoint(), routeAdvance.endpoint(), routeFeed.endpoint(), routePendingCommand.endpoint(),
		routePendingOrders.endpoint(), routeTSProjection.endpoint(), routeTSTakeoverBind.endpoint(), routeTSExit.endpoint(),
		routeClaimWriter.endpoint(), routePolicyAccept.endpoint(), routePolicyEvidence.endpoint(), routePolicyCancelEntries.endpoint(),
		routePolicyResume.endpoint(),
	} {
		table[e.name] = e
	}
	return table
}
