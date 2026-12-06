package biz

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rpc"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	RemoteSourceWeb      = "web"
	RemoteSourceTelegram = "telegram"
	RemoteSourceCLI      = "cli"
	RemoteSourceMCP      = "mcp"

	RemoteActionCloseOrder    = "close_order"
	RemoteActionTradingSwitch = "trading_switch"
	RemoteActionForceEnter    = "force_enter"
	RemoteActionSetJobParams  = "set_job_params"
	RemoteActionSetJobEnabled = "set_job_enabled"
	RemoteActionSetEntryPause = "set_entry_pause"
)

type RemoteCommand struct {
	Source       string
	Actor        string
	Account      string
	Action       string
	Idempotency  string
	Confirmed    bool
	OrderID      int64
	All          bool
	Enable       bool
	DisableHours int
	UntilMS      int64
	ExitTag      string
	ExecClose    func() (int, int, *errs.Error)
	// Principal is the authenticated identity for rate limits and idempotency.
	// Actor can additionally include a client label for audit.
	Principal           string
	Job                 RemoteJobID
	Entry               RemoteEntry
	Params              map[string]float64
	Script              *RemoteScript
	approval            *remoteMCPApproval
	notificationContext context.Context
}

type RemoteCommandResult struct {
	Idempotent    bool
	CloseNum      int
	FailNum       int
	UntilMS       int64
	Submitted     bool
	Notifications []rpc.NotificationTestResult
}

type remoteCommandKey struct {
	source, actor, account, action, key string
}

type remoteCommandOutcome struct {
	payload [32]byte
	result  RemoteCommandResult
	err     *errs.Error
}

type RemoteCommandService struct {
	deps    *RuntimeDeps
	audit   *remoteAuditWriter
	mu      sync.Mutex
	seen    map[remoteCommandKey]remoteCommandOutcome
	pending map[remoteCommandKey][32]byte
	lastHit map[string]time.Time
	now     func() time.Time
	jobsMu  sync.Mutex
	jobs    map[remoteJobKey]*remoteJobState
	scripts RemoteScriptController
	// realApprovals is set by the API layer only when allow_real_account and every prerequisite hold.
	realApprovals atomic.Bool
}

// SetRealAccountApprovals opens the approval dispatch path to a real (non dry_run) account. Default closed.
func (s *RemoteCommandService) SetRealAccountApprovals(on bool) { s.realApprovals.Store(on) }

// approvalEnvOK reports whether approved MCP commands may be dispatched here: always on dry_run, and on a
// real account only when explicitly enabled and the runtime has exactly one tradable account.
func (s *RemoteCommandService) approvalEnvOK() bool {
	if s.deps == nil || s.deps.Core == nil {
		return false
	}
	if s.deps.Core.RunEnv == core.RunEnvDryRun && !s.deps.Core.EnvReal {
		return true
	}
	if !s.realApprovals.Load() {
		return false
	}
	tradable := 0
	for _, acc := range s.deps.AccountConfigs() {
		if acc != nil && !acc.NoTrade {
			tradable++
		}
	}
	return tradable == 1
}

func NewRemoteCommandService() *RemoteCommandService {
	return &RemoteCommandService{
		seen:    make(map[remoteCommandKey]remoteCommandOutcome),
		pending: make(map[remoteCommandKey][32]byte),
		lastHit: make(map[string]time.Time),
		now:     time.Now,
		jobs:    make(map[remoteJobKey]*remoteJobState),
	}
}

func NewRemoteCommandServiceWithRuntimeDeps(deps RuntimeDeps) *RemoteCommandService {
	service := NewRemoteCommandService()
	service.deps = &deps
	if deps.Config != nil {
		path := remoteAuditPathForConfig(deps.Config.DataDir, deps.ConfigView())
		service.audit = getRemoteAuditWriter(deps.Core, path)
	}
	return service
}

var defaultRemoteCommandService = NewRemoteCommandService()

func RunRemoteCommand(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	return defaultRemoteCommandService.Run(cmd)
}

func (s *RemoteCommandService) Run(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	return s.run(cmd, false)
}

func (s *RemoteCommandService) run(cmd RemoteCommand, botClose bool) (*RemoteCommandResult, *errs.Error) {
	if cmd.Source == RemoteSourceMCP && cmd.approval == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "server approval required")
	}
	if cmd.Source == "" || cmd.Action == "" || cmd.Account == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "source/action/account required")
	}
	if cmd.Actor == "" {
		cmd.Actor = cmd.Source
	}
	if err := CheckKillSwitch(cmd.Source); err != nil {
		s.mu.Lock()
		s.auditLocked(cmd, "rejected", nil, err)
		s.mu.Unlock()
		return nil, err
	}
	if err := s.checkAccount(cmd.Account); err != nil {
		s.mu.Lock()
		s.auditLocked(cmd, "rejected", nil, err)
		s.mu.Unlock()
		return nil, err
	}
	if isScriptAction(cmd.Action) && cmd.Idempotency == "" {
		cmd.Idempotency = s.scriptDefaultKey(cmd)
	}
	hasIdempotency := cmd.Idempotency != "" || (cmd.Action == RemoteActionCloseOrder && cmd.OrderID > 0)
	if hasIdempotency && cmd.Idempotency == "" {
		cmd.Idempotency = cmd.defaultKey()
	}
	key := remoteCommandKey{cmd.Source, cmd.commandPrincipal(), cmd.Account, cmd.Action, cmd.Idempotency}
	var payload [32]byte
	if hasIdempotency {
		switch cmd.Action {
		case RemoteActionCloseOrder:
			encoded, _ := json.Marshal(struct {
				OrderID   int64
				All       bool
				Confirmed bool
				ExitTag   string
				BotOrders bool
			}{cmd.OrderID, cmd.All, cmd.Confirmed, cmd.ExitTag, botClose})
			payload = sha256.Sum256(encoded)
		case RemoteActionForceEnter, RemoteActionSetJobParams, RemoteActionSetJobEnabled, RemoteActionSetEntryPause:
			encoded, err := json.Marshal(struct {
				Job          RemoteJobID
				Entry        RemoteEntry
				Params       map[string]float64
				Confirmed    bool
				Enable       bool
				DisableHours int
				UntilMS      int64
			}{cmd.Job, cmd.Entry, cmd.Params, cmd.Confirmed, cmd.Enable, cmd.DisableHours, cmd.UntilMS})
			if err != nil {
				return nil, errs.NewMsg(errs.CodeParamInvalid, "invalid command payload")
			}
			payload = sha256.Sum256(encoded)
		case RemoteActionScriptActivate, RemoteActionScriptDisable, RemoteActionScriptRollback,
			RemoteActionScriptEnter, RemoteActionScriptExit:
			payload = scriptPayloadDigest(cmd)
		}
	}

	s.mu.Lock()
	if hasIdempotency {
		outcome, seen := s.seen[key]
		pending, inProgress := s.pending[key]
		if seen && outcome.payload != payload || inProgress && pending != payload {
			err := errs.NewMsg(errs.CodeParamInvalid, "idempotency key already used with a different payload")
			s.auditLocked(cmd, "rejected", nil, err)
			s.mu.Unlock()
			return nil, err
		}
		if seen {
			s.auditLocked(cmd, "idempotent", &outcome.result, outcome.err)
			s.mu.Unlock()
			cp := outcome.result
			cp.Notifications = slices.Clone(cp.Notifications)
			cp.Idempotent = true
			return &cp, outcome.err
		}
		if inProgress {
			// the same command is still executing; never run it twice concurrently
			s.auditLocked(cmd, "in_progress", nil, nil)
			s.mu.Unlock()
			return nil, errs.NewMsg(core.ErrOutOfResource, "remote command already in progress")
		}
	}
	now := s.now()
	rateKey, minGap := cmd.rateLimit()
	if last, ok := s.lastHit[rateKey]; minGap > 0 && ok && now.Sub(last) < minGap {
		s.auditLocked(cmd, "rate_limited", nil, nil)
		s.mu.Unlock()
		return nil, errs.NewMsg(core.ErrOutOfResource, "remote command rate limited")
	}
	if minGap > 0 {
		s.lastHit[rateKey] = now
	}
	if hasIdempotency {
		// Web callers can pass strings backed by a pooled request buffer.
		key.actor = strings.Clone(key.actor)
		key.account = strings.Clone(key.account)
		key.key = strings.Clone(key.key)
		s.pending[key] = payload
	}
	s.mu.Unlock()

	if hasIdempotency {
		defer func() {
			s.mu.Lock()
			delete(s.pending, key)
			s.mu.Unlock()
		}()
	}
	if cmd.approval != nil {
		if err := cmd.approval.check(); err != nil {
			s.mu.Lock()
			s.auditLocked(cmd, "rejected", nil, err)
			s.mu.Unlock()
			return nil, err
		}
	}
	var res *RemoteCommandResult
	var err *errs.Error
	switch cmd.Action {
	case RemoteActionCloseOrder:
		res, err = s.runClose(cmd, botClose)
	case RemoteActionTradingSwitch:
		res, err = s.runTradingSwitch(cmd)
	case RemoteActionForceEnter:
		res, err = s.runForceEnter(cmd)
	case RemoteActionSetJobParams, RemoteActionSetJobEnabled:
		res, err = s.runJobControl(cmd)
	case RemoteActionSetEntryPause:
		res, err = s.runEntryPause(cmd)
	case RemoteActionTestNotifications:
		res, err = s.runNotificationTest(cmd)
	case RemoteActionScriptActivate, RemoteActionScriptDisable, RemoteActionScriptRollback:
		res, err = s.runScriptControl(cmd)
	case RemoteActionScriptEnter, RemoteActionScriptExit:
		res, err = s.runScriptIntent(cmd)
	default:
		err = errs.NewMsg(errs.CodeParamInvalid, "invalid remote action: %s", cmd.Action)
	}

	s.mu.Lock()
	if hasIdempotency && res != nil && (err == nil || res.Submitted || cmd.Action == RemoteActionCloseOrder) {
		// Close results start at the dispatch boundary. An error there can
		// follow submission even when the manager reports zero successes.
		cached := *res
		cached.Notifications = slices.Clone(cached.Notifications)
		s.seen[key] = remoteCommandOutcome{payload: payload, result: cached, err: err}
	}
	if err == nil {
		s.auditLocked(cmd, "ok", res, nil)
	} else {
		s.auditLocked(cmd, "error", res, err)
	}
	s.mu.Unlock()
	return res, err
}

func (cmd RemoteCommand) commandPrincipal() string {
	if cmd.Principal != "" {
		return cmd.Principal
	}
	return cmd.Actor
}

func (s *RemoteCommandService) checkAccount(account string) *errs.Error {
	accounts := config.Accounts
	if s.deps != nil {
		accounts = s.deps.AccountConfigs()
	}
	cfg := accounts[account]
	if cfg == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "account invalid: %s", account)
	}
	if cfg.NoTrade {
		return errs.NewMsg(errs.CodeParamInvalid, "account no trade permission: %s", account)
	}
	return nil
}

func (s *RemoteCommandService) runClose(cmd RemoteCommand, botClose bool) (*RemoteCommandResult, *errs.Error) {
	if cmd.approval != nil {
		return s.runApprovedMCPClose(cmd)
	}
	if cmd.All && !cmd.Confirmed {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "close all requires confirmation")
	}
	if !cmd.All && cmd.OrderID <= 0 {
		// OrderID<=0 must never fall through to "close every order"; that needs explicit All.
		return nil, errs.NewMsg(errs.CodeParamInvalid, "invalid order id: %d", cmd.OrderID)
	}
	exec := cmd.ExecClose
	if botClose {
		var err *errs.Error
		exec, err = s.prepareBotClose(cmd)
		if err != nil {
			return nil, err
		}
	}
	if exec == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "close executor required")
	}
	closeNum, failNum, err := exec()
	return &RemoteCommandResult{CloseNum: closeNum, FailNum: failNum, Submitted: closeNum > 0}, err
}

func (s *RemoteCommandService) runTradingSwitch(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if cmd.Enable == (cmd.DisableHours > 0 || cmd.UntilMS > 0) {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "set exactly one trading switch action")
	}
	var untilMS int64
	nowMS := btime.TimeMS
	if s.deps != nil {
		if s.deps.Core == nil || s.deps.Clock == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "runtime core and clock are required")
		}
		nowMS = s.deps.Clock.TimeMS
	}
	if cmd.Enable {
		if s.deps != nil {
			s.deps.Core.SetNoEnterUntil(cmd.Account, 0)
		} else {
			core.SetLegacyNoEnterUntil(cmd.Account, 0)
		}
	} else {
		untilMS = cmd.UntilMS
		if untilMS == 0 {
			untilMS = nowMS() + int64(cmd.DisableHours)*3600*1000
		}
		if s.deps != nil {
			s.deps.Core.SetNoEnterUntil(cmd.Account, untilMS)
		} else {
			core.SetLegacyNoEnterUntil(cmd.Account, untilMS)
		}
	}
	return &RemoteCommandResult{UntilMS: untilMS}, nil
}

func (s *RemoteCommandService) auditLocked(cmd RemoteCommand, status string, res *RemoteCommandResult, err *errs.Error) {
	if log.L().Core().Enabled(zap.InfoLevel) {
		var storage [12]zap.Field
		fields := append(storage[:0],
			zap.String("source", cmd.Source),
			zap.String("actor", cmd.Actor),
			zap.String("account", cmd.Account),
			zap.String("action", cmd.Action),
			zap.String("idempotency", cmd.Idempotency),
			zap.String("status", status),
		)
		if cmd.OrderID > 0 {
			fields = append(fields, zap.Int64("order_id", cmd.OrderID))
		}
		if cmd.All {
			fields = append(fields, zap.Bool("all", true))
		}
		if res != nil {
			fields = append(fields, zap.Int("close_num", res.CloseNum), zap.Int("fail_num", res.FailNum), zap.Int64("until_ms", res.UntilMS))
		}
		if err != nil {
			fields = append(fields, zap.Error(err))
		}
		log.Info("remote command audit", fields...)
	}
	_ = s.appendRemoteAudit(cmd, status, res, err)
}

func (cmd RemoteCommand) defaultKey() string {
	parts := []string{cmd.Source, cmd.Actor, cmd.Account, cmd.Action}
	if cmd.OrderID > 0 {
		parts = append(parts, fmt.Sprintf("order:%d", cmd.OrderID))
	}
	if cmd.All {
		parts = append(parts, "all")
	}
	if cmd.Enable {
		parts = append(parts, "enable")
	}
	if cmd.DisableHours > 0 {
		parts = append(parts, fmt.Sprintf("disable:%d", cmd.DisableHours))
	}
	if cmd.UntilMS > 0 {
		parts = append(parts, fmt.Sprintf("until:%d", cmd.UntilMS))
	}
	return strings.Join(parts, ":")
}

func CloseBotOrdersRemote(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	return defaultRemoteCommandService.CloseOrders(cmd)
}

func (s *RemoteCommandService) CloseOrders(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if cmd.ExitTag == "" {
		cmd.ExitTag = core.ExitTagUserExit
	}
	cmd.Action = RemoteActionCloseOrder
	return s.run(cmd, true)
}

func (s *RemoteCommandService) prepareBotClose(cmd RemoteCommand) (func() (int, int, *errs.Error), *errs.Error) {
	req := &strat.ExitReq{Tag: cmd.ExitTag, Force: true}
	if s.deps != nil {
		if s.deps.Orders == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
		}
		openOrders, lock := s.deps.Orders.GetOpenODs(cmd.Account)
		lock.Lock()
		orders := make([]*ormo.InOutOrder, 0, len(openOrders))
		for _, order := range openOrders {
			// Terminal projections stay in the registry on execution-backed managers.
			if order == nil || order.Status >= ormo.InOutStatusFullExit {
				continue
			}
			if cmd.OrderID <= 0 || order.ID == cmd.OrderID {
				orders = append(orders, order)
			}
		}
		lock.Unlock()
		if cmd.OrderID > 0 && len(orders) == 0 {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "order not found: %d", cmd.OrderID)
		}
		if s.deps.Trading == nil || s.deps.Trading.OrderManager(cmd.Account) == nil {
			return nil, errs.NewMsg(core.ErrRunTime, "order manager is not initialized: %s", cmd.Account)
		}
		return func() (int, int, *errs.Error) {
			return CloseAccOrdersWithState(s.deps.Trading, cmd.Account, orders, req)
		}, nil
	}
	orders, err := FindOpenOrders(cmd.Account, cmd.OrderID)
	if err != nil {
		return nil, err
	}
	if GetOdMgr(cmd.Account) == nil {
		return nil, errs.NewMsg(errs.CodeRunTime, "order manager not found for account: %s", cmd.Account)
	}
	return func() (int, int, *errs.Error) {
		return CloseAccOrders(cmd.Account, orders, req)
	}, nil
}

func FindOpenOrders(account string, orderID int64) ([]*ormo.InOutOrder, *errs.Error) {
	sess, conn, err := ormo.Conn(orm.DbTrades, false)
	if err != nil {
		return nil, errs.New(errs.CodeRunTime, err)
	}
	defer conn.Close()
	orders, getErr := sess.GetOrders(ormo.GetOrdersArgs{
		TaskID: ormo.GetTaskID(account),
		Status: 1,
	})
	if getErr != nil {
		return nil, errs.New(errs.CodeRunTime, getErr)
	}
	if orderID <= 0 {
		return orders, nil
	}
	for _, od := range orders {
		if od.ID == orderID {
			return []*ormo.InOutOrder{od}, nil
		}
	}
	return nil, errs.NewMsg(errs.CodeParamInvalid, "order not found: %d", orderID)
}
