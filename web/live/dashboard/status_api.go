package dashboard

import (
	"context"
	"github.com/banbox/banexg/utils"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	ords "github.com/banbox/banbot/biz/orders"
	rollpkg "github.com/banbox/banbot/biz/rolls"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/account"
	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	ledgerpkg "github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/orders"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/gofiber/fiber/v2"
)

type DashboardSignal struct {
	State     string `json:"state"`
	UpdatedMS int64  `json:"updated_ms"`
}

type dashboardHealth struct {
	Process        DashboardSignal `json:"process"`
	Market         DashboardSignal `json:"market"`
	Connection     DashboardSignal `json:"connection"`
	Reconciliation DashboardSignal `json:"reconciliation"`
	Strategy       DashboardSignal `json:"strategy"`
}

type dashboardPosition struct {
	Instrument string    `json:"instrument"`
	Direction  string    `json:"direction"`
	Notional   *dnum.Dec `json:"notional"`
}

type dashboardOrder struct {
	ID         string                `json:"id"`
	Instrument string                `json:"instrument"`
	Side       ledger.OrderSide      `json:"side"`
	State      ledger.RealOrderState `json:"state"`
	Steps      int64                 `json:"steps"`
	Filled     int64                 `json:"filled"`
	Uncertain  bool                  `json:"uncertain"`
	ObservedAt int64                 `json:"observed_at_ms,omitempty"`
}

type dashboardLot struct {
	ID         ledger.VirtualLotID `json:"id"`
	Strategy   ledger.StrategyID   `json:"strategy"`
	Instrument string              `json:"instrument"`
	Steps      int64               `json:"steps"`
	Cost       dnum.Dec            `json:"cost"`
}

type ExecutionStatus struct {
	Health      dashboardHealth  `json:"health"`
	Mode        string           `json:"mode"`
	Environment string           `json:"environment"`
	Currency    string           `json:"currency"`
	Equity      *float64         `json:"equity"`
	Available   *float64         `json:"available"`
	Lots        []dashboardLot   `json:"lots"`
	Orders      []dashboardOrder `json:"orders"`
	Recovery    string           `json:"recovery"`
	SenderPID   *int             `json:"sender_pid"`
	RiskFrozen  *bool            `json:"risk_frozen"`
	// AccountReady is false while the execution account is not reconciled: new entries are refused
	// (account_not_ready). Nil without an execution account. NoTrade is the account's no_trade setting.
	AccountReady       *bool                           `json:"account_ready,omitempty"`
	NoTrade            bool                            `json:"no_trade,omitempty"`
	LastReconciliation *DashboardSignal                `json:"last_reconciliation"`
	LastLossStop       *account.DashboardLossStop      `json:"last_loss_stop"`
	FactorTargets      *portfolio.FactorDashboardState `json:"factor_targets,omitempty"`
	StrategyJobs       []common.StrategyJobStatus      `json:"strategy_jobs,omitempty"`
	Diagnostics        *HubDiagnostics                 `json:"diagnostics,omitempty"`
	// Settlement is the delivery state of the account's settlement events: the Hub's record and this robot's host.
	Settlement *settlementStatus `json:"settlement,omitempty"`
	// OrderHalt is the order-rate guard of an embedded execution account (Halted: sending is stopped until reset).
	OrderHalt *orders.OrderHaltStatus `json:"order_halt,omitempty"`
	// EntryGate is the merged entry gate of the bound execution account: allow_open false lists every reason new
	// entries are refused (operator, loss_stop, maintenance_margin, order_rate_halt).
	EntryGate *account.EntryGateStatus `json:"entry_gate,omitempty"`
	// ExitAlerts are the exit orders cancelled or refused by the venue in the last 24 hours.
	ExitAlerts []account.ExitAlert `json:"exit_alerts,omitempty"`
	// RollFailures lists the contract rolls whose old leg could not be closed.
	RollFailures []rollpkg.RollFailure `json:"roll_failures,omitempty"`
	// Feed is the age of the account's market data, so that a page can say the data is stale while the API
	// still answers. Only ages and times are reported: the page applies the staleness rule.
	Feed *feedStatus `json:"feed,omitempty"`
}

// feedStatus is measured on the runtime clock (now_ms). A field is omitted while the fact is unknown.
type feedStatus struct {
	NowMS   int64 `json:"now_ms"`
	StartMS int64 `json:"start_ms,omitempty"`
	// LastBarMS, ExpectedBarMS and MinTimeframeMS describe the instrument furthest behind its calendar: the close of
	// its newest bar, the open of the next bar its calendar expects (LastBarMS around the clock) and its finest
	// period. Pair names it.
	Pair           string `json:"pair,omitempty"`
	LastBarMS      int64  `json:"last_bar_ms,omitempty"`
	LastBarAgeMS   *int64 `json:"last_bar_age_ms,omitempty"`
	ExpectedBarMS  int64  `json:"expected_bar_ms,omitempty"`
	HeartbeatMS    int64  `json:"heartbeat_ms,omitempty"`
	HeartbeatAgeMS *int64 `json:"heartbeat_age_ms,omitempty"`
	// Before the first bar MinTimeframeMS is the smallest timeframe of the account's strategy jobs.
	MinTimeframeMS int64 `json:"min_timeframe_ms,omitempty"`
}

func (h *Dashboard) feedStatus(account string, now int64, market *common.DashboardMarket, jobs []common.StrategyJobStatus) *feedStatus {
	if market == nil {
		return nil
	}
	feed := &feedStatus{NowMS: now, StartMS: h.StartAt(), HeartbeatMS: market.LastMS.Load()}
	// instruments no job trades any more are not waited for; a continuous job trades the contract in effect
	tracked := map[string]bool{}
	for _, byStrategy := range h.Jobs(account) {
		for _, job := range byStrategy {
			if job == nil || job.Ins == nil {
				continue
			}
			tracked[job.Ins.Symbol] = true
			if mapped := job.Facts().Mapped(); mapped != nil {
				tracked[mapped.Symbol] = true
			}
		}
	}
	bar, seen := market.Lagging(now, tracked)
	if seen {
		feed.Pair, feed.LastBarMS, feed.ExpectedBarMS, feed.MinTimeframeMS = bar.Symbol, bar.BarMS, bar.ExpectedMS, bar.PeriodMS
	}
	age := func(at int64) *int64 {
		if at <= 0 {
			return nil
		}
		v := max(0, now-at)
		return &v
	}
	feed.LastBarAgeMS, feed.HeartbeatAgeMS = age(feed.LastBarMS), age(feed.HeartbeatMS)
	for _, job := range jobs {
		if seen {
			break
		}
		if secs, err := utils.TFToSecSafe(job.TF); err == nil && secs > 0 {
			if ms := int64(secs) * 1000; feed.MinTimeframeMS == 0 || ms < feed.MinTimeframeMS {
				feed.MinTimeframeMS = ms
			}
		}
	}
	return feed
}

type settlementStatus struct {
	Degraded bool                  `json:"degraded"`
	Hub      *account.SettleStatus `json:"hub,omitempty"`
	Robot    *account.SettleHealth `json:"robot,omitempty"`
	// Warnings are receivables the settlement host could not schedule for payment (typed, code receivable_no_pay_time).
	Warnings []account.SettleWarning `json:"warnings,omitempty"`
}

type riskSummary struct {
	Currency        string              `json:"currency"`
	GrossExposure   *dnum.Dec           `json:"gross_exposure"`
	Positions       []dashboardPosition `json:"positions"`
	MarginUsed      *float64            `json:"margin_used"`
	DailyDrawdown   *float64            `json:"daily_drawdown"`
	AccountDrawdown *float64            `json:"account_drawdown"`
	EntryEnabled    *bool               `json:"entry_enabled"`
	EntryUntilMS    int64               `json:"entry_until_ms"`
	// ExitAlerts are the exit orders cancelled or refused by the venue in the last 24 hours.
	ExitAlerts []account.ExitAlert `json:"exit_alerts,omitempty"`
}

func RegisterDashboardMarket(app *fiber.App, deps *biz.RuntimeDeps) *common.DashboardMarket {
	if deps == nil || deps.Clock == nil {
		return nil
	}
	tracker := &common.DashboardMarket{NowMS: deps.Clock.TimeMS}
	app.Use("/api/bot", func(c *fiber.Ctx) error {
		c.Locals("dashboardMarket", tracker)
		return c.Next()
	})
	return tracker
}

func (h *Dashboard) DashboardRuntimeHealth(now int64, market *common.DashboardMarket) dashboardHealth {
	unknown := DashboardSignal{State: "unknown"}
	health := dashboardHealth{unknown, unknown, unknown, unknown, unknown}
	if h.Deps.Core != nil {
		health.Process = DashboardSignal{"normal", h.StartAt()}
		if !h.Deps.Core.IsBotRunning() {
			health.Process = DashboardSignal{"stalled", now}
		}
		if ctx := h.Deps.Core.Context(); ctx != nil && ctx.Err() != nil {
			health.Process = DashboardSignal{"error", now}
		}
	}
	var last, staleAfter int64
	if market != nil {
		last = market.LastMS.Load()
		if last > 0 {
			var interval int64
			market.Periods.Range(func(_, period any) bool {
				interval = shortestDashboardPeriod(interval, period.(*atomic.Int64).Load())
				return true
			})
			staleAfter = max(15_000, 2*interval)
		}
	}
	if last == 0 && h.Deps.Market != nil {
		copied := h.Deps.Market.PairCopied
		last = copied.LastCopiedMs()
		staleAfter = dashboardMarketStaleAfter(copied)
		// The feed is not stalled while the next bar any instrument's calendar expects has not started yet.
		if next := copied.LastBarMs(); last > 0 && next > last {
			staleAfter += min(next, now) - last
		}
	}
	if last > 0 {
		health.Market = DashboardSignal{"normal", last}
		if now-last > staleAfter {
			health.Market.State = "stalled"
		}
	}
	return health
}

func dashboardMarketStaleAfter(copied *marketstate.PairCopiedState) int64 {
	const minimum = int64(15_000)
	var interval int64
	for _, progress := range copied.GetPairCopieds() {
		interval = shortestDashboardPeriod(interval, progress[1])
	}
	return max(minimum, 2*interval)
}

func shortestDashboardPeriod(current, candidate int64) int64 {
	if candidate > 0 && (current == 0 || candidate < current) {
		return candidate
	}
	return current
}

func (h *Dashboard) readExecutionStatus(account string, market *common.DashboardMarket, includeFactorTargets bool) ExecutionStatus {
	return h.readExecutionStatusWithDiagnostics(account, market, includeFactorTargets, nil)
}

func (h *Dashboard) readExecutionStatusWithDiagnostics(account string, market *common.DashboardMarket, includeFactorTargets bool, diagnostics *HubDiagnostics) ExecutionStatus {
	ctx, cancel := h.DashboardContext()
	defer cancel()
	return h.readExecutionStatusWithContext(ctx, account, market, includeFactorTargets, diagnostics)
}

func (h *Dashboard) readExecutionStatusWithContext(ctx context.Context, account string, market *common.DashboardMarket, includeFactorTargets bool, diagnostics *HubDiagnostics) ExecutionStatus {
	now := h.NowMS()
	result := ExecutionStatus{Health: h.DashboardRuntimeHealth(now, market), Mode: "legacy", Environment: h.RunEnv()}
	result.StrategyJobs = h.ReadStrategyStatus(account, now)
	result.Feed = h.feedStatus(account, now, market, result.StrategyJobs)
	if cfg := h.Deps.AccountConfigs()[account]; cfg != nil {
		result.NoTrade = cfg.NoTrade
	}
	result.Health.Strategy = summarizeStrategyJobs(result.StrategyJobs)
	ledger := h.ReadDashboardLedger(ctx, true)
	result.Diagnostics = diagnostics
	if diagnostics != nil {
		diagnostics.applyLedger(ledger)
	}
	if ledger.Mode == "" {
		return result
	}
	if robot, ok := ords.BoundSettleHealth(h.Deps); ok {
		result.Settlement = &settlementStatus{Degraded: robot.Degraded, Robot: &robot, Warnings: robot.Warnings}
	}
	result.OrderHalt = h.ReadOrderHalt(ctx, ledger)
	if gate, ok := ledger.EntryGate(ctx); ok {
		result.EntryGate = &gate
	}
	result.RollFailures = rollpkg.RollFailures(h.Deps, account)
	result.Mode, result.Currency = ledger.Mode, ledger.Currency
	metrics := h.DashboardMetrics(account, ledger.Snapshot)
	if metrics.Valid {
		result.Equity, result.Available = common.FiniteNumber(metrics.Equity), common.FiniteNumber(metrics.Available)
	}
	snapshot := ledger.Snapshot
	switch {
	case snapshot != nil || metrics.Valid:
		result.Health.Connection = DashboardSignal{"normal", now}
	case ledger.Hub != nil || ledger.HasOwner():
		result.Health.Connection = DashboardSignal{"error", now}
	}
	if ledger.HasOwner() && snapshot != nil {
		if state, owned, err := ledger.OwnerStatus(ctx, snapshot.Checkpoint, 0); owned && err == nil {
			result.applyAccountStatus(state)
			if state.Ready {
				result.Recovery = "active"
			} else {
				result.Recovery = "initializing"
			}
		}
	}
	if hub, ok := ledger.Hub.(accountpkg.RecoveryReporter); ok {
		if rows, err := hub.RecoveryStatuses(ctx); err == nil {
			for _, row := range rows {
				if row.Account == ledger.Account {
					result.Recovery = row.State
					result.Health.Connection = DashboardSignal{"normal", now}
					break
				}
			}
		}
	}
	if includeFactorTargets && (ledger.FactorOnly || h.FactorConfigured()) {
		state := portfolio.FactorStateFromLedger(true, h.ReadDashboardTargets(ctx, ledger), snapshot)
		state.Hub = ledger.Mode == "hub"
		result.FactorTargets = &state
	}
	if snapshot == nil {
		return result
	}
	if hub, ok := ledger.Hub.(interface {
		DashboardStatus(context.Context, ledgerpkg.AccountKey, int64) (accountpkg.DashboardAccountStatus, error)
	}); ok {
		if state, err := hub.DashboardStatus(ctx, ledger.Account, snapshot.Checkpoint); err == nil {
			result.applyAccountStatus(state)
		}
	}
	result.RiskFrozen = &snapshot.RiskFrozen
	result.ExitAlerts = recentExitAlerts(ctx, ledger, now)
	result.Lots = make([]dashboardLot, 0, len(snapshot.Lots))
	result.Orders = make([]dashboardOrder, 0, len(snapshot.Orders))
	for _, lot := range snapshot.Lots {
		result.Lots = append(result.Lots, dashboardLot{lot.ID, lot.Strategy, lot.Instrument.ID, lot.SignedSteps, lot.CostBasis})
	}
	for _, order := range snapshot.Orders {
		open, uncertain := dashboardOrderProgress(order.State)
		if !open {
			continue
		}
		result.Orders = append(result.Orders, dashboardOrder{
			order.Intent.ID, order.Intent.Instrument.ID, order.Intent.Side, order.State,
			order.Intent.Steps, order.FilledSteps, uncertain, order.Intent.Observation.AtMS,
		})
	}
	if snapshot.RiskFrozen {
		result.Health.Reconciliation = DashboardSignal{State: "error"}
	}
	return result
}

func summarizeStrategyJobs(jobs []common.StrategyJobStatus) DashboardSignal {
	signal := DashboardSignal{State: "unknown"}
	if len(jobs) > 0 {
		signal.State = "normal"
	}
	for _, job := range jobs {
		signal.UpdatedMS = max(signal.UpdatedMS, job.LastBarMS)
		switch job.State {
		case "stalled":
			signal.State = "stalled"
		case "unknown":
			if signal.State == "normal" {
				signal.State = "unknown"
			}
		}
	}
	return signal
}

func (s *ExecutionStatus) applyAccountStatus(state account.DashboardAccountStatus) {
	if s.Diagnostics != nil {
		s.Diagnostics.AccountStatus = "ready"
	}
	if state.SenderPID > 0 {
		s.SenderPID = &state.SenderPID
	}
	s.LastLossStop = state.LastLossStop
	if state.Settle != nil {
		if s.Settlement == nil {
			s.Settlement = &settlementStatus{}
		}
		s.Settlement.Hub = state.Settle
		s.Settlement.Degraded = s.Settlement.Degraded || state.Settle.Degraded
	}
	s.AccountReady = &state.Ready
	if !state.Ready {
		s.Health.Reconciliation = DashboardSignal{State: "stalled"}
	}
	if state.ReconciledAt > 0 {
		s.LastReconciliation = &DashboardSignal{"normal", state.ReconciledAt}
		if state.Ready {
			s.Health.Reconciliation = *s.LastReconciliation
		}
	}
}

func (h *Dashboard) readRiskSummary(account string) riskSummary {
	ctx, cancel := h.DashboardContext()
	defer cancel()
	return h.readRiskSummaryWithContext(ctx, account)
}

func (h *Dashboard) readRiskSummaryWithContext(ctx context.Context, account string) riskSummary {
	now := h.NowMS()
	ledger := h.ReadDashboardLedger(ctx, false)
	until := h.NoEnterUntil(account)
	result := riskSummary{Currency: ledger.Currency, EntryUntilMS: until}
	enabled := until <= now
	if cfg := h.Deps.AccountConfigs()[account]; cfg != nil && cfg.NoTrade {
		enabled = false
	}
	if !enabled || ledger.Mode == "" {
		result.EntryEnabled = &enabled
	}
	if ledger.Mode == "" {
		return result
	}
	metrics := h.DashboardMetrics(account, ledger.Snapshot)
	if metrics.Valid {
		if metrics.Equity >= metrics.Available && metrics.Available > 0 {
			result.MarginUsed = common.FiniteNumber(metrics.Equity - metrics.Available)
		}
		if peak := h.Deps.Strategies.AccountPeakEquity(account); peak > 0 {
			result.AccountDrawdown = common.FiniteNumber(max(0, 1-metrics.Equity/peak))
		}
	}
	// The owner's gate answers for Hub robots too, which have no local owner to read the pause state from.
	if gate, ok := ledger.EntryGate(ctx); ok {
		enabled = enabled && gate.Open
		result.EntryEnabled = &enabled
	}
	if ledger.Snapshot == nil {
		return result
	}
	if ledger.Snapshot.RiskFrozen {
		enabled = false
		result.EntryEnabled = &enabled
	}
	result.ExitAlerts = recentExitAlerts(ctx, ledger, now)
	if hub, ok := ledger.Hub.(interface {
		DashboardStatus(context.Context, ledgerpkg.AccountKey, int64) (accountpkg.DashboardAccountStatus, error)
	}); ok {
		if state, err := hub.DashboardStatus(ctx, ledger.Account, 0); err == nil && !state.Ready {
			enabled = false
			result.EntryEnabled = &enabled
		}
	}
	if ledger.HasOwner() {
		dayStart := time.UnixMilli(now).UTC().Truncate(24 * time.Hour).UnixMilli()
		if state, _, err := ledger.OwnerStatus(ctx, 0, dayStart); err == nil {
			result.EntryUntilMS = max(result.EntryUntilMS, state.PausedUntilMS)
			enabled = enabled && result.EntryUntilMS <= now && state.Ready
			result.EntryEnabled = &enabled
			if metrics.Valid && state.DailyPeak != nil {
				result.DailyDrawdown = common.FiniteNumber(max(0, 1-metrics.Equity/state.DailyPeak.InexactFloat64()))
			}
		}
	}
	instrumentSymbols := h.DashboardInstrumentSymbols()
	result.Positions, result.GrossExposure = dashboardExposure(ledger.Snapshot.ActualPositions, func(inst ledgerpkg.Instrument) dnum.Dec {
		if ledger.Hub != nil && !h.GatewayRead {
			q, err := ledger.Hub.VisibleQuote(ctx, ledger.Account, inst.ID)
			if err == nil && q.Bid.IsPositive() && q.Ask.GreaterThanOrEqual(q.Bid) {
				return q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
			}
		}
		return h.DashboardLocalMark(instrumentSymbols, inst)
	})
	return result
}

func recentExitAlerts(ctx context.Context, ledger biz.DashboardLedger, now int64) []account.ExitAlert {
	var recent []account.ExitAlert
	for _, alert := range ledger.ExitAlerts(ctx) {
		if now-alert.AtMS <= (24 * time.Hour).Milliseconds() {
			recent = append(recent, alert)
		}
	}
	return recent
}

func dashboardExposure(lots []ledger.VirtualLot, mark func(ledger.Instrument) dnum.Dec) ([]dashboardPosition, *dnum.Dec) {
	positions := make([]dashboardPosition, 0, len(lots))
	gross := dnum.Zero
	complete := true
	for _, lot := range lots {
		if lot.SignedSteps == 0 {
			continue
		}
		row := dashboardPosition{Instrument: lot.Instrument.ID, Direction: "long"}
		if lot.SignedSteps < 0 {
			row.Direction = "short"
		}
		if price := mark(lot.Instrument); price.IsPositive() && lot.Instrument.ValidMark(price) {
			value := lot.Instrument.Notional(lot.SignedSteps, price).Abs()
			row.Notional = &value
			gross = gross.Add(value)
		} else {
			complete = false
		}
		positions = append(positions, row)
	}
	slices.SortFunc(positions, func(a, b dashboardPosition) int { return strings.Compare(a.Instrument, b.Instrument) })
	if !complete {
		return positions, nil
	}
	return positions, &gross
}

func (h *Dashboard) RegStatusAPI(api fiber.Router) {
	h.regEventsAPI(api)
}
