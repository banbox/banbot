package hub

import (
	"context"
	"encoding/json"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/lifecycle"
)

// Every Hub command, declared once. The request of an account command is its Account plus the command's own
// payload; hubAccountCmd[T] is that shape, each T a distinct request type. Adding a command is one entry here
// (plus its row in hubRouteTable and a typed HubClient method).

type hubAccountReq struct{ Account ledger.AccountKey }

type HubAccountCmd[T any] struct {
	Account ledger.AccountKey
	Command T
}

type hubStrategyReq struct {
	Account  ledger.AccountKey
	Strategy ledger.StrategyID
}

type hubInstrumentReq struct {
	Account    ledger.AccountKey
	Instrument string
}

type hubLimitPriceReq struct {
	Account    ledger.AccountKey
	Instrument string
	Side       ledger.OrderSide
	Seconds    int
}

type hubSettledReq struct {
	Account    ledger.AccountKey
	Instrument ledger.Instrument
	Option     bool
}

type hubThroughReq struct {
	Account ledger.AccountKey
	Through int64
}

type hubEventsReq struct {
	Account    ledger.AccountKey
	Projection string
	Limit      int
}

type hubAdvanceReq struct {
	Account    ledger.AccountKey
	Projection string
	Through    int64
}

type hubUnfreezeReply struct {
	Refused string `json:"refused,omitempty"`
}

type hubAlignReq struct {
	Account ledger.AccountKey
	Apply   bool
	Digest  string
	By      string
}

type hubAlignReply struct {
	Alignment account.Alignment
	Refused   string `json:"refused,omitempty"`
}

type hubExchangeDataReq struct {
	Account ledger.AccountKey
	Request core.ExchangeDataRequest
}

type hubExchangeDataReply struct {
	Data    json.RawMessage `json:"data,omitempty"`
	Refused string          `json:"refused,omitempty"`
}

type hubResetHaltReq struct {
	Account ledger.AccountKey
	By      string
}

type hubSetGateReq struct {
	Account ledger.AccountKey
	Closed  bool
	By      string
	Note    string
}

type hubLeaseReq struct {
	Account    ledger.AccountKey
	Strategies []ledger.StrategyID
	Path       string
	Epoch      int64
	AllExits   bool
}

type hubAdmissionReq struct {
	Account    ledger.AccountKey
	Registrant string
	Policy     store.AdmissionPolicy
}

type HubSettleStateReq struct {
	Account ledger.AccountKey
	Version int
}

type hubRebalanceReq struct {
	Account ledger.AccountKey
	Plan    account.StrategyRebalance
	NowMS   int64
}

// hubPolicyResumeReply is ResumePolicy's receipt and whether the plan was found.
type hubPolicyResumeReply struct {
	Receipt account.PolicyReceipt
	Found   bool
}

// hubLifecycleReply is the account's lifecycle snapshot, nil before the account is up.
type hubLifecycleReply struct{ Snapshot *lifecycle.Snapshot }

func (r hubPolicyResumeReply) HubSendFailed(err error) bool { return r.Receipt.HubSendFailed(err) }

var (
	routeWriterLease = NewHubRoute("writer-lease", func(ctx context.Context, h *Hub, r hubStrategyReq) (HubWriterLease, error) {
		return h.WriterLease(ctx, r.Account, r.Strategy)
	})
	routeRegister = NewHubRoute("register", func(ctx context.Context, h *Hub, r HubAccountRegistration) (HubNone, error) {
		return HubNone{}, h.Register(ctx, r)
	})
	routeMoneyScales = NewHubRoute("money-scales", func(ctx context.Context, h *Hub, r hubAccountReq) (store.MoneyScales, error) {
		return h.MoneyScales(ctx, r.Account)
	})
	routeRegisterContributor = NewHubRoute("register-contributor", func(ctx context.Context, h *Hub, r HubAccountCmd[account.HubContributorRegistration]) (HubNone, error) {
		return HubNone{}, h.RegisterContributor(ctx, r.Account, r.Command)
	})
	routeSnapshot = NewHubRoute("snapshot", func(ctx context.Context, h *Hub, r hubAccountReq) (ledger.AccountSnapshot, error) {
		return h.Snapshot(ctx, r.Account)
	})
	routeRecoveryStatus = NewHubRoute("recovery_status", func(ctx context.Context, h *Hub, _ HubNone) ([]HubRecoveryStatus, error) {
		return h.RecoveryStatuses(ctx)
	})
	routeDashboardStatus = NewHubRoute("dashboard-status", func(ctx context.Context, h *Hub, r hubThroughReq) (account.DashboardAccountStatus, error) {
		return h.DashboardStatus(ctx, r.Account, r.Through)
	})
	routeDashboardTargets = NewHubRoute("dashboard-targets", func(ctx context.Context, h *Hub, r hubAccountReq) (*DashboardTargetPlan, error) {
		return h.DashboardTargets(ctx, r.Account)
	})
	routeLifecycle = NewHubRoute("lifecycle", func(_ context.Context, h *Hub, r hubAccountReq) (hubLifecycleReply, error) {
		return hubLifecycleReply{Snapshot: h.lifecycleSnapshot(r.Account)}, nil
	})
	routeSetLossStop = NewHubRoute("set-loss-stop", func(ctx context.Context, h *Hub, r HubAccountCmd[store.LossStopPolicy]) (HubNone, error) {
		return HubNone{}, h.SetLossStopPolicy(ctx, r.Account, r.Command)
	})
	routeOrderHalt = NewHubRoute("order-halt", func(ctx context.Context, h *Hub, r hubAccountReq) (store.OrderHalt, error) {
		return h.OrderHaltStatus(ctx, r.Account)
	})
	routeResetOrderHalt = NewHubRoute("reset-order-halt", func(ctx context.Context, h *Hub, r hubResetHaltReq) (HubNone, error) {
		return HubNone{}, h.ResetOrderHalt(ctx, r.Account, r.By)
	})
	// a refusal is part of the reply: route errors reach the caller only as a generic failure, and the operator
	// needs to know why the account stays frozen
	routeUnfreezeRisk = NewHubRoute("unfreeze-risk", func(ctx context.Context, h *Hub, r hubResetHaltReq) (hubUnfreezeReply, error) {
		return hubUnfreezeReply{Refused: account.FailureText(h.UnfreezeRisk(ctx, r.Account, r.By))}, nil
	})
	routeAlignExchange = NewHubRoute("align-exchange", func(ctx context.Context, h *Hub, r hubAlignReq) (hubAlignReply, error) {
		out, err := h.AlignExchange(ctx, r.Account, r.Apply, r.Digest, r.By)
		return hubAlignReply{Alignment: out, Refused: account.FailureText(err)}, nil
	})
	routeExchangeData = NewHubRoute("exchange-data", func(ctx context.Context, h *Hub, r hubExchangeDataReq) (hubExchangeDataReply, error) {
		out, err := h.ReadExchangeData(ctx, r.Account, r.Request)
		return hubExchangeDataReply{Data: out, Refused: account.FailureText(err)}, nil
	})
	routeEntryGate = NewHubRoute("entry-gate", func(ctx context.Context, h *Hub, r hubAccountReq) (store.EntryGateStatus, error) {
		return h.EntryGateStatus(ctx, r.Account)
	})
	routeSetEntryGate = NewHubRoute("set-entry-gate", func(ctx context.Context, h *Hub, r hubSetGateReq) (store.EntryGateStatus, error) {
		return h.SetEntryGate(ctx, r.Account, r.Closed, r.By, r.Note)
	})
	routeBindLease = NewHubRoute("bind-lease", func(ctx context.Context, h *Hub, r hubLeaseReq) (HubNone, error) {
		return HubNone{}, h.BindStrategyLeases(ctx, r.Account, r.Strategies, r.Path, r.Epoch, r.AllExits)
	})
	routeUnbindLease = NewHubRoute("unbind-lease", func(ctx context.Context, h *Hub, r hubLeaseReq) (HubNone, error) {
		return HubNone{}, h.UnbindStrategyLeases(ctx, r.Account, r.Strategies, r.Path, r.Epoch)
	})
	routeLossStop = NewHubRoute("loss-stop", func(ctx context.Context, h *Hub, r hubAccountReq) (store.LossStopStatus, error) {
		return h.LossStopStatus(ctx, r.Account)
	})
	routeSetAdmission = NewHubRoute("set-admission", func(ctx context.Context, h *Hub, r hubAdmissionReq) (HubNone, error) {
		return HubNone{}, h.SetAdmissionPolicy(ctx, r.Account, r.Registrant, r.Policy)
	})
	routeAdmission = NewHubRoute("admission", func(ctx context.Context, h *Hub, r hubAccountReq) (store.AdmissionStatus, error) {
		return h.AdmissionStatus(ctx, r.Account)
	})
	routeOrderReopen = NewHubRoute("order-reopen", func(ctx context.Context, h *Hub, r HubAccountCmd[store.OrderReopen]) (bool, error) {
		return h.ReopenRejectedOrder(ctx, r.Account, r.Command)
	})
	routeAccountRisk = NewHubRoute("account-risk", func(ctx context.Context, h *Hub, r hubAccountReq) (ledger.PortfolioRisk, error) {
		return h.AccountRisk(ctx, r.Account)
	})
	routeStrategyTotals = NewHubRoute("strategy-totals", func(ctx context.Context, h *Hub, r hubStrategyReq) (store.StrategyTotals, error) {
		return h.StrategyTotals(ctx, r.Account, r.Strategy)
	})
	routeVisibleQuote = NewHubRoute("visible-quote", func(ctx context.Context, h *Hub, r hubInstrumentReq) (ledger.VisibleQuote, error) {
		return h.VisibleQuote(ctx, r.Account, r.Instrument)
	})
	routeDefaultLimitPrice = NewHubRoute("default-limit-price", func(ctx context.Context, h *Hub, r hubLimitPriceReq) (float64, error) {
		return h.DefaultLimitPrice(ctx, r.Account, r.Instrument, r.Side, r.Seconds)
	})
	routeInstrumentSettled = NewHubRoute("instrument-settled", func(ctx context.Context, h *Hub, r hubSettledReq) (bool, error) {
		return h.InstrumentSettled(ctx, r.Account, r.Instrument, r.Option)
	})
	RouteSettleEvent = NewHubRoute("settle-event", func(ctx context.Context, h *Hub, r HubAccountCmd[SettleEnvelope]) (account.SettleOutcome, error) {
		return h.ApplySettleEvent(ctx, r.Account, r.Command)
	}).withUnsupported(ErrSettleUnsupported)
	RouteSettleState = NewHubRoute("settle-state", func(ctx context.Context, h *Hub, r HubSettleStateReq) (SettleStateReply, error) {
		state, err := h.SettleState(ctx, r.Account, r.Version)
		return SettleStateReply{Version: account.SettleProtocolVersion, State: state}, err
	}).withUnsupported(ErrSettleUnsupported)
	routeSettleMarket = NewHubRoute("settle-market", func(ctx context.Context, h *Hub, r HubAccountCmd[MarketStateEnvelope]) (HubNone, error) {
		return HubNone{}, h.SetMarketState(ctx, r.Account, r.Command)
	}).withUnsupported(ErrSettleUnsupported)
	routeSettleStatus = NewHubRoute("settle-status", func(ctx context.Context, h *Hub, r hubAccountReq) (account.SettleStatus, error) {
		return h.SettleStatus(ctx, r.Account)
	}).withUnsupported(ErrSettleUnsupported)
	RouteRebalance = NewHubRoute("rebalance", func(ctx context.Context, h *Hub, r hubRebalanceReq) (HubNone, error) {
		return HubNone{}, h.RebalanceStrategy(ctx, r.Account, r.Plan, r.NowMS)
	})
	routeTargetResume = NewHubRoute("target-resume", func(ctx context.Context, h *Hub, r HubAccountCmd[HubTargetResume]) (HubTargetRecovery, error) {
		return h.ResumeStrategyTarget(ctx, r.Account, r.Command)
	})
	routeEvents = NewHubRoute("events", func(ctx context.Context, h *Hub, r hubEventsReq) ([]store.CommittedEvent, error) {
		return h.ProjectionEvents(ctx, r.Account, r.Projection, r.Limit)
	})
	routeAdvance = NewHubRoute("advance", func(ctx context.Context, h *Hub, r hubAdvanceReq) (HubNone, error) {
		return HubNone{}, h.AdvanceProjection(ctx, r.Account, r.Projection, r.Through)
	})
	routeFeed = NewHubRoute("feed", func(ctx context.Context, h *Hub, r HubAccountCmd[account.PendingFeedObservation]) (bool, error) {
		return h.ObservePendingFeed(ctx, r.Account, r.Command)
	})
	RoutePendingCommand = NewHubRoute("pending-command", func(ctx context.Context, h *Hub, r HubAccountCmd[account.PendingCommand]) (int64, error) {
		return h.ApplyPendingCommand(ctx, r.Account, r.Command)
	}).WithEntryRejections(func(r HubAccountCmd[account.PendingCommand]) bool { return r.Command.Action == account.PendingCreate })
	routePendingOrders = NewHubRoute("pending-orders", func(ctx context.Context, h *Hub, r hubAccountReq) ([]ledger.PendingDefinition, error) {
		return h.PendingOrders(ctx, r.Account)
	})
	routeTSProjection = NewHubRoute("ts-projection", func(ctx context.Context, h *Hub, r HubAccountCmd[account.TimeSeriesProjectionRequest]) (account.TimeSeriesProjectionPage, error) {
		return h.TimeSeriesProjection(ctx, r.Account, r.Command)
	})
	routeTSTakeoverBind = NewHubRoute("ts-takeover-bind", func(ctx context.Context, h *Hub, r HubAccountCmd[account.TimeSeriesTakeoverBinding]) (HubNone, error) {
		return HubNone{}, h.BindTimeSeriesTakeover(ctx, r.Account, r.Command)
	})
	RouteTSExit = NewHubRoute("ts-exit", func(ctx context.Context, h *Hub, r HubAccountCmd[account.TimeSeriesExitCommand]) ([]account.TimeSeriesExitResult, error) {
		return h.ApplyTimeSeriesExit(ctx, r.Account, r.Command)
	})
	routeClaimWriter = NewHubRoute("claim-writer", func(ctx context.Context, h *Hub, r HubAccountCmd[account.StrategyWriterClaim]) (account.StrategyWriterLease, error) {
		return h.ClaimStrategyWriter(ctx, r.Account, r.Command)
	})
	routePolicyAccept = NewHubRoute("policy-accept", func(ctx context.Context, h *Hub, r HubAccountCmd[account.PolicyAcceptance]) (account.PolicyReceipt, error) {
		return h.AcceptPolicyBatch(ctx, r.Account, r.Command)
	})
	routePolicyEvidence = NewHubRoute("policy-evidence", func(ctx context.Context, h *Hub, r hubStrategyReq) (account.PolicyEvidence, error) {
		return h.PolicyEvidence(ctx, r.Account, r.Strategy)
	})
	routePolicyCancelEntries = NewHubRoute("policy-cancel-entries", func(ctx context.Context, h *Hub, r HubAccountCmd[store.HubPolicyEntriesCancel]) (HubNone, error) {
		return HubNone{}, h.CancelPolicyEntries(ctx, r.Account, r.Command)
	})
	routePolicyResume = NewHubRoute("policy-resume", func(ctx context.Context, h *Hub, r HubAccountCmd[HubPolicyResume]) (hubPolicyResumeReply, error) {
		receipt, found, err := h.ResumePolicy(ctx, r.Account, r.Command)
		return hubPolicyResumeReply{Receipt: receipt, Found: found}, err
	})
)

// hubRouteTable is the socket server's dispatch table: every route above, by wire name.
func HubRouteTable() map[string]hubEndpoint {
	table := map[string]hubEndpoint{}
	for _, e := range []hubEndpoint{
		routeWriterLease.endpoint(), routeRegister.endpoint(), routeMoneyScales.endpoint(), routeRegisterContributor.endpoint(), routeSnapshot.endpoint(),
		routeRecoveryStatus.endpoint(), routeDashboardStatus.endpoint(), routeDashboardTargets.endpoint(), routeLifecycle.endpoint(),
		routeSetLossStop.endpoint(), routeOrderHalt.endpoint(), routeResetOrderHalt.endpoint(), routeUnfreezeRisk.endpoint(), routeAlignExchange.endpoint(), routeExchangeData.endpoint(), routeEntryGate.endpoint(), routeSetEntryGate.endpoint(), routeBindLease.endpoint(), routeUnbindLease.endpoint(), routeLossStop.endpoint(), routeOrderReopen.endpoint(),
		routeSetAdmission.endpoint(), routeAdmission.endpoint(), routeAccountRisk.endpoint(), routeStrategyTotals.endpoint(),
		routeVisibleQuote.endpoint(), routeDefaultLimitPrice.endpoint(), routeInstrumentSettled.endpoint(), RouteSettleEvent.endpoint(),
		RouteSettleState.endpoint(), routeSettleStatus.endpoint(), routeSettleMarket.endpoint(), RouteRebalance.endpoint(), routeTargetResume.endpoint(),
		routeEvents.endpoint(), routeAdvance.endpoint(), routeFeed.endpoint(), RoutePendingCommand.endpoint(),
		routePendingOrders.endpoint(), routeTSProjection.endpoint(), routeTSTakeoverBind.endpoint(), RouteTSExit.endpoint(),
		routeClaimWriter.endpoint(), routePolicyAccept.endpoint(), routePolicyEvidence.endpoint(), routePolicyCancelEntries.endpoint(),
		routePolicyResume.endpoint(),
	} {
		table[e.name] = e
	}
	return table
}
