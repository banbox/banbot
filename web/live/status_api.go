package live

import (
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/strat"
	"github.com/gofiber/fiber/v2"
)

type dashboardSignal struct {
	State     string `json:"state"`
	UpdatedMS int64  `json:"updated_ms"`
}

type dashboardHealth struct {
	Process        dashboardSignal `json:"process"`
	Market         dashboardSignal `json:"market"`
	Connection     dashboardSignal `json:"connection"`
	Reconciliation dashboardSignal `json:"reconciliation"`
	Strategy       dashboardSignal `json:"strategy"`
}

type dashboardPosition struct {
	Instrument string    `json:"instrument"`
	Direction  string    `json:"direction"`
	Notional   *dnum.Dec `json:"notional"`
}

type dashboardOrder struct {
	ID         string                   `json:"id"`
	Instrument string                   `json:"instrument"`
	Side       execution.OrderSide      `json:"side"`
	State      execution.RealOrderState `json:"state"`
	Steps      int64                    `json:"steps"`
	Filled     int64                    `json:"filled"`
	Uncertain  bool                     `json:"uncertain"`
	ObservedAt int64                    `json:"observed_at_ms,omitempty"`
}

type dashboardLot struct {
	ID         execution.VirtualLotID `json:"id"`
	Strategy   execution.StrategyID   `json:"strategy"`
	Instrument string                 `json:"instrument"`
	Steps      int64                  `json:"steps"`
	Cost       dnum.Dec               `json:"cost"`
}

type executionStatus struct {
	Health             dashboardHealth              `json:"health"`
	Mode               string                       `json:"mode"`
	Environment        string                       `json:"environment"`
	Currency           string                       `json:"currency"`
	Equity             *float64                     `json:"equity"`
	Available          *float64                     `json:"available"`
	Lots               []dashboardLot               `json:"lots"`
	Orders             []dashboardOrder             `json:"orders"`
	Recovery           string                       `json:"recovery"`
	SenderPID          *int                         `json:"sender_pid"`
	RiskFrozen         *bool                        `json:"risk_frozen"`
	LastReconciliation *dashboardSignal             `json:"last_reconciliation"`
	LastLossStop       *execution.DashboardLossStop `json:"last_loss_stop"`
	FactorTargets      *factorDashboardState        `json:"factor_targets,omitempty"`
	StrategyJobs       []strategyJobStatus          `json:"strategy_jobs,omitempty"`
	Diagnostics        *hubDiagnostics              `json:"diagnostics,omitempty"`
	// Settlement is the delivery state of the account's settlement events: the Hub's record and this robot's host.
	Settlement *settlementStatus `json:"settlement,omitempty"`
	// OrderHalt is the order-rate guard of an embedded execution account (Halted: sending is stopped until reset).
	OrderHalt *orderHaltStatus `json:"order_halt,omitempty"`
	// RollFailures lists the contract rolls whose old leg could not be closed.
	RollFailures []biz.RollFailure `json:"roll_failures,omitempty"`
}

type orderHaltStatus struct {
	Halted   bool  `json:"halted"`
	SinceMS  int64 `json:"since_ms,omitempty"`
	Sent     int   `json:"sent,omitempty"`
	Limit    int   `json:"limit,omitempty"`
	WindowMS int64 `json:"window_ms,omitempty"`
	// Reason is why sending stopped; Restored marks a halt read back from the account store after a restart.
	Reason   string `json:"reason,omitempty"`
	Restored bool   `json:"restored,omitempty"`
}

type settlementStatus struct {
	Degraded bool                    `json:"degraded"`
	Hub      *execution.SettleStatus `json:"hub,omitempty"`
	Robot    *execution.SettleHealth `json:"robot,omitempty"`
	// Warnings are receivables the settlement host could not schedule for payment (typed, code receivable_no_pay_time).
	Warnings []execution.SettleWarning `json:"warnings,omitempty"`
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
}

type dashboardLedger struct {
	Mode, Currency string
	Account        execution.AccountKey
	Hub            biz.HubDashboardReader
	FactorOnly     bool
	Snapshot       *execution.AccountSnapshot
	SnapshotError  error
}

type dashboardMarket struct {
	lastMS  atomic.Int64
	periods sync.Map // sid -> *atomic.Int64, latest positive period in milliseconds
	nowMS   func() int64
}

func registerDashboardMarket(app *fiber.App, deps *biz.RuntimeDeps) *dashboardMarket {
	if deps == nil || deps.Clock == nil {
		return nil
	}
	tracker := &dashboardMarket{nowMS: deps.Clock.TimeMS}
	app.Use("/api/bot", func(c *fiber.Ctx) error {
		c.Locals("dashboardMarket", tracker)
		return c.Next()
	})
	return tracker
}

func (m *dashboardMarket) observe(msg *data.SeriesMsg) {
	if m == nil || msg == nil || len(msg.Rows) == 0 {
		return
	}
	for i := len(msg.Rows) - 1; i >= 0; i-- {
		row := msg.Rows[i]
		if row == nil || row.IsWarmUp {
			continue
		}
		now := m.nowMS()
		if msg.TFSecs > 0 {
			period := int64(msg.TFSecs) * 1000
			value, ok := m.periods.Load(msg.Sid)
			if !ok {
				initial := new(atomic.Int64)
				initial.Store(period)
				value, _ = m.periods.LoadOrStore(msg.Sid, initial)
			}
			value.(*atomic.Int64).Store(period)
		}
		for last := m.lastMS.Load(); now > last; last = m.lastMS.Load() {
			if m.lastMS.CompareAndSwap(last, now) {
				break
			}
		}
		return
	}
}

func (h *apiHandlers) dashboardLedgerBinding(includeFactorOnly bool) dashboardLedger {
	var ledger dashboardLedger
	switch {
	case h.deps.SharedExecution != nil:
		account := h.deps.SharedExecution
		ledger.Mode, ledger.Account = "embedded", account.AccountKey()
	case h.deps.HubOrderBridge != nil:
		bridge := h.deps.HubOrderBridge
		ledger.Mode, ledger.Account, ledger.Hub = "hub", bridge.Account, bridge.Client
	default:
		reader := biz.BoundHubAccountReader(*h.deps)
		if reader == nil {
			return ledger
		}
		ledger.Mode, ledger.Currency, ledger.FactorOnly = "hub", reader.Currency(), true
		if !includeFactorOnly {
			return ledger
		}
		ledger.Account, ledger.Hub = reader.DashboardAccount()
	}
	return ledger
}

func (h *apiHandlers) readDashboardLedger(ctx context.Context, includeFactorOnly bool) dashboardLedger {
	ledger := h.dashboardLedgerBinding(includeFactorOnly)
	var snapshot execution.AccountSnapshot
	var err error
	switch {
	case ledger.Mode == "embedded":
		snapshot, err = h.deps.SharedExecution.Snapshot(ctx)
	case ledger.Hub != nil:
		snapshot, err = ledger.Hub.Snapshot(ctx, ledger.Account)
	default:
		return ledger
	}
	ledger.Currency = ledger.Account.SettlementDomain
	ledger.SnapshotError = err
	if err == nil {
		ledger.Snapshot = &snapshot
	}
	return ledger
}

func (h *apiHandlers) dashboardRuntimeHealth(now int64, market *dashboardMarket) dashboardHealth {
	unknown := dashboardSignal{State: "unknown"}
	health := dashboardHealth{unknown, unknown, unknown, unknown, unknown}
	if h.deps.Core != nil {
		health.Process = dashboardSignal{"normal", h.startAt()}
		if !h.deps.Core.IsBotRunning() {
			health.Process = dashboardSignal{"stalled", now}
		}
		if ctx := h.deps.Core.Context(); ctx != nil && ctx.Err() != nil {
			health.Process = dashboardSignal{"error", now}
		}
	}
	var last, staleAfter int64
	if market != nil {
		last = market.lastMS.Load()
		if last > 0 {
			var interval int64
			market.periods.Range(func(_, period any) bool {
				interval = shortestDashboardPeriod(interval, period.(*atomic.Int64).Load())
				return true
			})
			staleAfter = max(15_000, 2*interval)
		}
	}
	if last == 0 && h.deps.Market != nil {
		copied := h.deps.Market.PairCopied
		last = copied.LastCopiedMs()
		staleAfter = dashboardMarketStaleAfter(copied)
		// The feed is not stalled while the next bar any instrument's calendar expects has not started yet.
		if next := copied.LastBarMs(); last > 0 && next > last {
			staleAfter += min(next, now) - last
		}
	}
	if last > 0 {
		health.Market = dashboardSignal{"normal", last}
		if now-last > staleAfter {
			health.Market.State = "stalled"
		}
	}
	return health
}

func dashboardMarketStaleAfter(copied *com.PairCopiedState) int64 {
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

func (h *apiHandlers) dashboardContext() (context.Context, context.CancelFunc) {
	ctx := context.Background()
	if h.deps.Core != nil && h.deps.Core.Context() != nil {
		ctx = h.deps.Core.Context()
	}
	return context.WithTimeout(ctx, 3*time.Second)
}

func (h *apiHandlers) readExecutionStatus(account string, market *dashboardMarket, includeFactorTargets bool) executionStatus {
	return h.readExecutionStatusWithDiagnostics(account, market, includeFactorTargets, nil)
}

func (h *apiHandlers) readExecutionStatusWithDiagnostics(account string, market *dashboardMarket, includeFactorTargets bool, diagnostics *hubDiagnostics) executionStatus {
	ctx, cancel := h.dashboardContext()
	defer cancel()
	return h.readExecutionStatusWithContext(ctx, account, market, includeFactorTargets, diagnostics)
}

func (h *apiHandlers) readExecutionStatusWithContext(ctx context.Context, account string, market *dashboardMarket, includeFactorTargets bool, diagnostics *hubDiagnostics) executionStatus {
	now := h.nowMS()
	result := executionStatus{Health: h.dashboardRuntimeHealth(now, market), Mode: "legacy", Environment: h.runEnv()}
	result.StrategyJobs = h.readStrategyStatus(account, now)
	result.Health.Strategy = summarizeStrategyJobs(result.StrategyJobs)
	ledger := h.readDashboardLedger(ctx, true)
	result.Diagnostics = diagnostics
	if diagnostics != nil {
		diagnostics.applyLedger(ledger)
	}
	if ledger.Mode == "" {
		return result
	}
	if robot, ok := biz.BoundSettleHealth(*h.deps); ok {
		result.Settlement = &settlementStatus{Degraded: robot.Degraded, Robot: &robot, Warnings: robot.Warnings}
	}
	result.OrderHalt = h.readOrderHalt(ctx, ledger)
	result.RollFailures = biz.RollFailures(*h.deps, account)
	result.Mode, result.Currency = ledger.Mode, ledger.Currency
	metrics := h.dashboardMetrics(account, ledger.Snapshot)
	if metrics.Valid {
		result.Equity, result.Available = finiteNumber(metrics.Equity), finiteNumber(metrics.Available)
	}
	snapshot := ledger.Snapshot
	switch {
	case snapshot != nil || metrics.Valid:
		result.Health.Connection = dashboardSignal{"normal", now}
	case ledger.Hub != nil || ledger.Mode == "embedded":
		result.Health.Connection = dashboardSignal{"error", now}
	}
	if ledger.Mode == "embedded" && snapshot != nil {
		if state, err := h.deps.SharedExecution.DashboardStatus(ctx, snapshot.Checkpoint, 0); err == nil {
			result.applyAccountStatus(state)
			if state.Ready {
				result.Recovery = "active"
			} else {
				result.Recovery = "initializing"
			}
		}
	}
	if hub, ok := ledger.Hub.(interface {
		RecoveryStatuses(context.Context) ([]execution.HubRecoveryStatus, error)
	}); ok {
		if rows, err := hub.RecoveryStatuses(ctx); err == nil {
			for _, row := range rows {
				if row.Account == ledger.Account {
					result.Recovery = row.State
					result.Health.Connection = dashboardSignal{"normal", now}
					break
				}
			}
		}
	}
	if includeFactorTargets && (ledger.FactorOnly || h.factorConfigured()) {
		state := factorStateFromLedger(true, h.readDashboardTargets(ctx, ledger), snapshot)
		state.Hub = ledger.Mode == "hub"
		result.FactorTargets = &state
	}
	if snapshot == nil {
		return result
	}
	if hub, ok := ledger.Hub.(interface {
		DashboardStatus(context.Context, execution.AccountKey, int64) (execution.DashboardAccountStatus, error)
	}); ok {
		if state, err := hub.DashboardStatus(ctx, ledger.Account, snapshot.Checkpoint); err == nil {
			result.applyAccountStatus(state)
		}
	}
	result.RiskFrozen = &snapshot.RiskFrozen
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
		result.Health.Reconciliation = dashboardSignal{State: "error"}
	}
	return result
}

func summarizeStrategyJobs(jobs []strategyJobStatus) dashboardSignal {
	signal := dashboardSignal{State: "unknown"}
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

func (s *executionStatus) applyAccountStatus(state execution.DashboardAccountStatus) {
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
	if !state.Ready {
		s.Health.Reconciliation = dashboardSignal{State: "stalled"}
	}
	if state.ReconciledAt > 0 {
		s.LastReconciliation = &dashboardSignal{"normal", state.ReconciledAt}
		if state.Ready {
			s.Health.Reconciliation = *s.LastReconciliation
		}
	}
}

func finiteNumber(value float64) *float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil
	}
	return &value
}

func (h *apiHandlers) readRiskSummary(account string) riskSummary {
	ctx, cancel := h.dashboardContext()
	defer cancel()
	return h.readRiskSummaryWithContext(ctx, account)
}

func (h *apiHandlers) readRiskSummaryWithContext(ctx context.Context, account string) riskSummary {
	now := h.nowMS()
	ledger := h.readDashboardLedger(ctx, false)
	until := h.noEnterUntil(account)
	result := riskSummary{Currency: ledger.Currency, EntryUntilMS: until}
	enabled := until <= now
	if cfg := h.deps.AccountConfigs()[account]; cfg != nil && cfg.NoTrade {
		enabled = false
	}
	if !enabled || ledger.Mode == "" {
		result.EntryEnabled = &enabled
	}
	if ledger.Mode == "" {
		return result
	}
	metrics := h.dashboardMetrics(account, ledger.Snapshot)
	if metrics.Valid {
		if metrics.Equity >= metrics.Available && metrics.Available > 0 {
			result.MarginUsed = finiteNumber(metrics.Equity - metrics.Available)
		}
		if peak := h.deps.Strategies.AccountPeakEquity(account); peak > 0 {
			result.AccountDrawdown = finiteNumber(max(0, 1-metrics.Equity/peak))
		}
	}
	if ledger.Snapshot == nil {
		return result
	}
	if ledger.Snapshot.RiskFrozen {
		enabled = false
		result.EntryEnabled = &enabled
	}
	if owner := h.deps.SharedExecution; owner != nil {
		dayStart := time.UnixMilli(now).UTC().Truncate(24 * time.Hour).UnixMilli()
		if state, err := owner.DashboardStatus(ctx, 0, dayStart); err == nil {
			result.EntryUntilMS = max(result.EntryUntilMS, state.PausedUntilMS)
			enabled = enabled && result.EntryUntilMS <= now
			result.EntryEnabled = &enabled
			if metrics.Valid && state.DailyPeak != nil {
				result.DailyDrawdown = finiteNumber(max(0, 1-metrics.Equity/state.DailyPeak.InexactFloat64()))
			}
		}
	}
	instrumentSymbols := h.dashboardInstrumentSymbols()
	result.Positions, result.GrossExposure = dashboardExposure(ledger.Snapshot.ActualPositions, func(inst execution.Instrument) dnum.Dec {
		if ledger.Hub != nil && !h.gatewayRead {
			q, err := ledger.Hub.VisibleQuote(ctx, ledger.Account, inst.ID)
			if err == nil && q.Bid.IsPositive() && q.Ask.GreaterThanOrEqual(q.Bid) {
				return q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
			}
		}
		return h.dashboardLocalMark(instrumentSymbols, inst)
	})
	return result
}

func (h *apiHandlers) dashboardMetrics(account string, snapshot *execution.AccountSnapshot) strat.AccountMetrics {
	if h.gatewayRead {
		return h.gatewayExecutionMetrics(snapshot)
	}
	_, metrics, _, _ := h.executionAccount(account)
	return metrics
}

func (h *apiHandlers) dashboardInstrumentSymbols() map[string]string {
	instrumentSymbols := make(map[string]string)
	bridge := h.deps.SharedOrderBridge
	if bridge == nil && h.deps.HubOrderBridge != nil {
		bridge = &h.deps.HubOrderBridge.Bridge
	}
	if bridge != nil {
		for symbol, instrument := range bridge.Instruments {
			instrumentSymbols[instrument.ID] = symbol
		}
	}
	return instrumentSymbols
}

func (h *apiHandlers) dashboardLocalMark(symbols map[string]string, inst execution.Instrument) dnum.Dec {
	for _, symbol := range []string{symbols[inst.ID], inst.ID} {
		if symbol != "" {
			if price := h.price(symbol); price > 0 && finiteNumber(price) != nil {
				return dnum.NewFromFloat(price)
			}
		}
	}
	return dnum.Zero
}

func dashboardExposure(lots []execution.VirtualLot, mark func(execution.Instrument) dnum.Dec) ([]dashboardPosition, *dnum.Dec) {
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

func (h *apiHandlers) regStatusAPI(api fiber.Router) {
	api.Get("/exec_status", func(c *fiber.Ctx) error {
		return h.withStatusAccount(c, func(account string) error {
			market, _ := c.Locals("dashboardMarket").(*dashboardMarket)
			if c.Query("diagnostics") == "1" {
				return h.getHubDiagnostics(c, account, market)
			}
			return c.JSON(h.readExecutionStatus(account, market, c.Query("factor_targets") == "1"))
		})
	})
	h.regEventsAPI(api)
}

func (h *apiHandlers) withStatusAccount(c *fiber.Ctx, handler FnAccCB) error {
	return wrapAccount(c, func(account string) error {
		if err := h.checkStatusAccount(account); err != nil {
			return err
		}
		return handler(account)
	})
}

// checkStatusAccount rejects accounts this robot does not serve.
func (h *apiHandlers) checkStatusAccount(account string) error {
	if h.deps.DefaultAccount != "" && account != h.deps.DefaultAccount {
		return fiber.NewError(fiber.StatusForbidden, "account unavailable on this robot")
	}
	return nil
}
