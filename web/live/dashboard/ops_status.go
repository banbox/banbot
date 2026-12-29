package dashboard

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

const liveDiagnosticPageLimit = 200

// statusOps are the runtime, lifecycle and diagnostic reads of an account.
func (h *Dashboard) statusOps() []op.Op {
	return []op.Op{
		common.AccountOp(h.Core, op.Meta{Name: "get_exec_status", Path: "/exec_status", Level: op.Read, Idempotent: true, Exposure: common.GatewayReadExposure,
			Summary: "Read execution status for the selected account"},
			func(ctx context.Context, account string, in execStatusIn) (ExecutionStatus, error) {
				if h.GatewayRead {
					return h.readExecutionStatusWithContext(ctx, account, common.MarketFrom(ctx), false, nil), nil
				}
				return h.readExecutionStatus(account, common.MarketFrom(ctx), in.FactorTargets), nil
			}),
		op.Operation[*Dashboard, execStatusIn, ExecutionStatus]{
			Meta: op.Meta{Name: "get_hub_diagnostics", Path: "/hub_diagnostics", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "Read execution status with ledger backlog and robot/owner shutdown evidence"},
			Handle: func(ctx context.Context, h *Dashboard, in execStatusIn) (ExecutionStatus, error) {
				return h.hubDiagnostics(ctx, in)
			},
		}.Bind(h),
		common.AccountOp(h.Core, op.Meta{Name: "get_shutdown_progress", Path: "/lifecycle", Level: op.Read, Idempotent: true, NoStore: true,
			Summary: "Read current and previous robot and execution-owner shutdown events"},
			func(ctx context.Context, account string, _ struct{}) (*portfolio.ShutdownProgress, error) {
				return h.ReadShutdownProgress(ctx, account), nil
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_exchange_symbols", Path: "/exs_map", Level: op.Read, Idempotent: true,
			Summary: "Read the instruments of every market of the runtime by canonical symbol"},
			func(context.Context, string, struct{}) (*symbolMapOut, error) {
				exsMap := h.SymbolMap()
				if exsMap == nil {
					return nil, errs.NewMsg(core.ErrBadConfig, "runtime symbols and core are required")
				}
				return &symbolMapOut{Symbols: base.SymbolViewMap(h.Deps.Symbols, exsMap)}, nil
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_private_exchange_data", Path: "/private_exchange_data", Level: op.Read, Idempotent: true,
			Summary: "Say whether private exchange data needs the credentials of the Hub account owner"},
			func(ctx context.Context, _ string, _ struct{}) (*privateDataOut, error) {
				return &privateDataOut{HubCredentialsRequired: h.PrivateDataUnavailable(ctx)}, nil
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_equity_curve", Path: "/equity_curve", Level: op.Read, Idempotent: true,
			Summary: "Read the stored equity curve of the bot (strategy profit) or the exchange account over time. Use it to see how the account value evolved; points are downsampled to max_points"},
			func(ctx context.Context, account string, in equityCurveIn) (*portfolio.EquityCurveResp, error) {
				if h.UnboundAccount(account) {
					return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
				}
				return h.ReadEquityCurve(ctx, account, portfolio.EquityCurveArgs{Kind: in.Kind, Start: in.StartMS, Stop: in.EndMS,
					MaxPoints: cmpDefault(in.MaxPoints, portfolio.EquityDefaultPoints)})
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_strategy_equity", Path: "/strategy_equity", Level: op.Read, Idempotent: true,
			Summary: "Read the daily contribution of each strategy and each market to the account equity curve (schema_version 1: dates, equity, strategies and markets as series plus unattributed, which sum to equity minus initial). Use it to see which strategy or market made or lost the account's money"},
			func(ctx context.Context, account string, in strategyEquityIn) (*metrics.StrategyEquity, error) {
				if h.UnboundAccount(account) {
					return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
				}
				return h.ReadStrategyEquity(ctx, account, portfolio.StrategyEquityArgs{Start: in.StartMS, Stop: in.EndMS})
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_order_detail", Path: "/order_detail", Level: op.Read, Idempotent: true,
			Summary: "Read one bot order for the selected account"}, h.orderDetail),
		common.AccountOp(h.Core, op.Meta{Name: "get_order_lifecycle", Path: "/order_lifecycle", Level: op.Read, Idempotent: true,
			Paging:  &op.Paging{Max: liveDiagnosticPageLimit, Default: 50},
			Summary: "Read a page of recorded lifecycle events for a bot order"}, h.orderLifecycle),
		common.AccountOp(h.Core, op.Meta{Name: "get_factor_state", Path: "/factor_state", Level: op.Read, Idempotent: true,
			Paging:  &op.Paging{Max: liveDiagnosticPageLimit, Default: 50},
			Summary: "Read factor ledger positions and pair state for the selected account"}, h.factorState),
		common.AccountOp(h.Core, op.Meta{Name: "query_audit", Path: "/remote_audit", Level: op.Read, Idempotent: true,
			Paging:  &op.Paging{Max: liveDiagnosticPageLimit, Default: 50},
			Summary: "Read account-scoped remote action audit records, newest first: the latest 200, or with from_ms/to_ms all of a time range"}, h.auditRecords),
		common.AccountOp(h.Core, op.Meta{Name: "tail_log", Path: "/log", Level: op.Read, Idempotent: true,
			Paging:  &op.Paging{Max: 1 << 20, Default: 16384},
			Summary: "Read a bounded page of the robot's process log; limit is in bytes and the cursor walks toward the file start"}, h.tailLog),
	}
}

type execStatusIn struct {
	FactorTargets bool `json:"factor_targets,omitempty" query:"factor_targets"`
}

func cmpDefault(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

type symbolMapOut struct {
	Symbols map[string]*base.SymbolView `json:"symbols"`
}

type privateDataOut struct {
	HubCredentialsRequired bool `json:"hub_credentials_required"`
}

type equityCurveIn struct {
	Kind      string `json:"kind,omitempty" query:"kind" validate:"omitempty,oneof=bot exchange" jsonschema:"bot (default) or exchange"`
	StartMS   int64  `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0"`
	EndMS     int64  `json:"end_ms,omitempty" query:"end_ms" validate:"gte=0"`
	MaxPoints int    `json:"max_points,omitempty" query:"max_points" validate:"gte=0,lte=2000" jsonschema:"1 to 2000, default 600"`
}

func (in *equityCurveIn) Validate() error {
	if in.Kind == "" {
		in.Kind = portfolio.EquityKindBot
	}
	return common.LiveRange(in.StartMS, in.EndMS)
}

type strategyEquityIn struct {
	StartMS int64 `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0"`
	EndMS   int64 `json:"end_ms,omitempty" query:"end_ms" validate:"gte=0"`
}

func (in *strategyEquityIn) Validate() error { return common.LiveRange(in.StartMS, in.EndMS) }

func (h *Dashboard) hubDiagnostics(ctx context.Context, in execStatusIn) (ExecutionStatus, error) {
	p, err := op.RequireAccount(ctx)
	if err != nil {
		return ExecutionStatus{}, err
	}
	// The execution transport identifies one bound account independently of the
	// JWT roles and optional runtime default. Check it before any evidence reads.
	if binding := h.DashboardLedgerBinding(true); binding.Mode != "" && binding.Account.Account != p.Account {
		return ExecutionStatus{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "account", Reason: "account unavailable"}
	}
	diagnostics := HubDiagnostics{Account: p.Account}
	result := h.readExecutionStatusWithDiagnostics(p.Account, common.MarketFrom(ctx), in.FactorTargets, &diagnostics)
	journal, readOwner := h.LifecycleSources(p.Account)
	diagnostics.Robot.State = "disabled"
	if journal != nil {
		runs := journal.Snapshot()
		diagnostics.Robot = projectShutdownEvidence(&runs)
	}
	diagnostics.Owner.State = "disabled"
	if result.Mode == "hub" {
		diagnostics.Owner.State = "missing"
		if readOwner != nil {
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			diagnostics.Owner = projectShutdownEvidence(readOwner(ctx))
		}
		if diagnostics.Owner.State == "missing" && diagnostics.Ledger == "offline" {
			diagnostics.Owner.State = "offline"
		}
	}
	return result, nil
}

type orderDetailIn struct {
	OrderID int64 `json:"order_id" query:"order_id" validate:"required,gt=0"`
}

func (in *orderDetailIn) Validate() error {
	if in.OrderID >= int64(math.MaxInt) {
		return op.Invalid("order_id", "invalid order ID")
	}
	return nil
}

func (h *Dashboard) orderDetail(ctx context.Context, account string, in orderDetailIn) (*portfolio.BotOrder, error) {
	order, err := h.ReadOrderDetail(ctx, account, int(in.OrderID))
	switch {
	case errors.Is(err, fiber.ErrNotFound):
		return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "order_id", Reason: "order not found"}
	case err != nil:
		return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "order_id", Reason: "order history unavailable"}
	}
	main := *order.IOrder
	main.Info = ""
	if main.TaskID > 0 {
		op.AnnotateSource(ctx, func(s *mcp.Source) { s.TaskID = &main.TaskID })
	}
	detail := portfolio.NewBotOrder(&ormo.InOutOrder{IOrder: &main, Enter: order.Enter, Exit: order.Exit}, order.CurPrice)
	detail.CurPriceMS = order.CurPriceMS
	return detail, nil
}

// orderLifecycleOut is the recorded lifecycle of a bot order; Events is one page.
type orderLifecycleOut struct {
	accountpkg.OrderLifecycle
	NextCursor    string `json:"next_cursor,omitempty"`
	HistoryShared bool   `json:"history_shared_across_accounts,omitempty"`
}

func (o orderLifecycleOut) Next() string { return o.NextCursor }

type orderLifecycleIn struct {
	op.PageIn
	OrderID int64 `json:"order_id" query:"order_id" validate:"required,gt=0"`
}

func (h *Dashboard) orderLifecycle(ctx context.Context, account string, in orderLifecycleIn) (orderLifecycleOut, error) {
	var none orderLifecycleOut
	offset, err := op.ParseOffsetCursor(in.Cursor)
	if err != nil {
		return none, err
	}
	missing := &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "order_id", Reason: "order lifecycle is unavailable for this order"}
	if h.Deps.Trading == nil {
		return none, missing
	}
	manager, ok := h.Deps.Trading.OrderManager(account).(*orders.TSOrderMgr)
	if !ok || manager == nil {
		return none, missing
	}
	ctx, cancel := context.WithTimeout(ctx, accountpkg.OrderLifecycleTimeout)
	defer cancel()
	order, lot, archiveKey, err := h.LookupLifecycleOrder(ctx, account, in.OrderID)
	if errors.Is(err, fiber.ErrNotFound) {
		return none, missing
	}
	if err != nil {
		return none, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "order_id", Reason: "order history unavailable"}
	}
	result, err := manager.ReadOrderLifecycle(ctx, order, lot, archiveKey)
	switch {
	case errors.Is(err, accountpkg.ErrOrderLifecycleUnavailable):
		return none, missing
	case errors.Is(err, accountpkg.ErrOrderLifecycleLimit):
		return none, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "order_id", Reason: "order lifecycle exceeds the recorded event limit"}
	case err != nil:
		return none, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "order_id", Reason: "order lifecycle unavailable"}
	}
	if order.TaskID > 0 {
		op.AnnotateSource(ctx, func(s *mcp.Source) { s.TaskID = &order.TaskID })
	}
	page := slicePage(result.Events, offset, in.Limit)
	result.Events = page.Items
	return orderLifecycleOut{OrderLifecycle: result, NextCursor: page.NextCursor,
		HistoryShared: h.HistoryShared() && order.Status >= ormo.InOutStatusFullExit && ormo.ArchiveKeyAccount(archiveKey) == ""}, nil
}

// slicePage returns the window of rows that starts at offset; the cursor of the next window is the end offset.
func slicePage[T any](rows []T, offset, limit int) op.Page[T] {
	start := min(offset, len(rows))
	end := start + min(limit, len(rows)-start)
	page := op.Page[T]{Items: []T{}}
	if start < end {
		page.Items = rows[start:end]
	}
	if end < len(rows) {
		page.NextCursor = op.IntCursor(int64(end))
	}
	return page
}

// factorStateOut is the factor dashboard state; positions and then pair states fill one page of limit rows.
type factorStateOut struct {
	portfolio.FactorDashboardState
	NextCursor string `json:"next_cursor,omitempty"`
}

func (o factorStateOut) Next() string { return o.NextCursor }

type factorStateIn struct {
	op.PageIn
	IncludePairs *bool `json:"include_pairs,omitempty" query:"include_pairs" jsonschema:"false skips the model pair states"`
}

func (h *Dashboard) factorState(ctx context.Context, account string, in factorStateIn) (factorStateOut, error) {
	offset, err := op.ParseOffsetCursor(in.Cursor)
	if err != nil {
		return factorStateOut{}, err
	}
	limit := in.Limit
	state, err := h.ReadFactorDetails(ctx, account, in.IncludePairs == nil || *in.IncludePairs)
	if err != nil {
		return factorStateOut{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "account", Reason: "factor state is unavailable for this account"}
	}
	// Page positions first, then individual model pairs. A strategy with no
	// pairs takes one slot so its availability can still be reported.
	out := factorStateOut{}
	positionCount := len(state.Positions)
	positions := slicePage(state.Positions, offset, limit)
	state.Positions = positions.Items
	out.NextCursor = positions.NextCursor
	pairOffset, remaining := max(0, offset-positionCount), limit-len(state.Positions)
	pairStates := make([]runner.DashboardStrategyPairs, 0)
	for _, strategy := range state.PairStates {
		count := max(1, len(strategy.Pairs))
		if pairOffset >= count {
			pairOffset -= count
			continue
		}
		if remaining == 0 {
			if out.NextCursor == "" {
				out.NextCursor = op.IntCursor(int64(offset + limit))
			}
			break
		}
		take := min(remaining, count-pairOffset)
		if len(strategy.Pairs) > 0 {
			strategy.Pairs = strategy.Pairs[pairOffset : pairOffset+take]
		}
		pairStates = append(pairStates, strategy)
		remaining -= take
		if pairOffset+take < count {
			out.NextCursor = op.IntCursor(int64(offset + limit))
			break
		}
		pairOffset = 0
	}
	state.PairStates = pairStates
	out.FactorDashboardState = state
	return out, nil
}

type auditIn struct {
	op.PageIn
	Source string `json:"source,omitempty" query:"source"`
	Action string `json:"action,omitempty" query:"action"`
	Actor  string `json:"actor,omitempty" query:"actor" jsonschema:"Only for interactive dashboard logins"`
	FromMS int64  `json:"from_ms,omitempty" query:"from_ms" validate:"gte=0"`
	ToMS   int64  `json:"to_ms,omitempty" query:"to_ms" validate:"gte=0"`
}

func (in *auditIn) Validate() error { return common.LiveRange(in.FromMS, in.ToMS) }

type auditRecord struct {
	control.RemoteAuditRecord
	// Actor shadows the record's: it is dropped (omitempty) unless the caller is an interactive login.
	Actor string `json:"actor,omitempty"`
}

type auditOut struct {
	Records    []auditRecord `json:"records"`
	Dropped    uint64        `json:"dropped"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

func (o auditOut) Next() string { return o.NextCursor }

func (h *Dashboard) auditRecords(ctx context.Context, account string, in auditIn) (auditOut, error) {
	p, _ := op.PrincipalFrom(ctx)
	if in.Actor != "" && !p.Verified {
		return auditOut{}, op.Invalid("actor", "filtering by actor needs an interactive dashboard login")
	}
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return auditOut{}, err
	}
	filter := control.RemoteAuditFilter{Account: account, Source: in.Source, Action: in.Action, Actor: in.Actor,
		FromMS: in.FromMS, ToMS: in.ToMS, Limit: liveDiagnosticPageLimit}
	// without a time range the list is the newest 200 matching records, a range is paged through
	ranged := in.FromMS > 0 || in.ToMS > 0
	switch {
	case ranged && offset > control.RemoteAuditMaxOffset:
		return auditOut{}, op.Invalid("cursor", "cursor is too far back, narrow the time range")
	case !ranged && offset >= liveDiagnosticPageLimit:
		return auditOut{}, op.Invalid("cursor", "cursor must be within the newest 200 matching records")
	case ranged:
		// one row more than the page tells whether another follows
		filter.Offset, filter.Limit = int(offset), in.Limit+1
	}
	records, err := h.Remote.RemoteAudit(filter)
	if err != nil {
		return auditOut{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "audit", Reason: "remote audit unavailable"}
	}
	at := int(offset)
	if ranged {
		at = 0
	}
	page := slicePage(records, at, in.Limit)
	if ranged && page.NextCursor != "" {
		page.NextCursor = op.IntCursor(offset + int64(in.Limit))
	}
	out := auditOut{Records: make([]auditRecord, 0, len(page.Items)), Dropped: h.Remote.RemoteAuditDropped(), NextCursor: page.NextCursor}
	for _, record := range page.Items {
		// Approval details are scoped to the applicant and dashboard admins; the actor can hold client
		// headers or private addresses, so only dashboard logins see it.
		record.ApprovalID = ""
		item := auditRecord{RemoteAuditRecord: record}
		if p.Verified {
			item.Actor = record.Actor
		}
		out.Records = append(out.Records, item)
	}
	return out, nil
}

type tailLogIn struct{ op.PageIn }

type logPage struct {
	Data       string `json:"data"`
	Start      int64  `json:"start"`
	NextCursor string `json:"next_cursor,omitempty"`
}

func (o logPage) Next() string { return o.NextCursor }

func (h *Dashboard) tailLog(_ context.Context, _ string, in tailLogIn) (logPage, error) {
	end, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return logPage{}, err
	}
	buf, start, err := h.ReadLog(int64(in.Limit), end)
	if err == portfolio.ErrNoLogFile {
		return logPage{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "log", Reason: "no log file"}
	}
	if err != nil {
		return logPage{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "log", Reason: "robot log is unavailable"}
	}
	// errors of venue and notification clients may quote a credential of the configuration
	page := logPage{Data: config.Scrub(string(buf), h.ConfigView().SecretStrings()), Start: start}
	if start > 0 {
		page.NextCursor = op.IntCursor(start)
	}
	return page, nil
}
