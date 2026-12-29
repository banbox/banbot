package control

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

	exacct "github.com/banbox/banbot/execution/account"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm/ormo"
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
	// PositionMode is the mode RemoteActionSetPositionMode switches to; ExecPositionMode runs the switch.
	PositionMode     string
	ExecPositionMode func(mode string) (PositionModeSwitchResult, *errs.Error)
	// Principal is the authenticated identity for rate limits and idempotency.
	// Actor can additionally include a client label for audit.
	Principal string
	Job       RemoteJobID
	Entry     RemoteEntry
	Params    map[string]float64
	Script    *RemoteScript
	// AlignDigest names the alignment preview RemoteActionAlignExchange applies.
	AlignDigest         string
	Approval            *RemoteMCPApproval `json:"-"` // set by the approval flow only
	notificationContext context.Context
	advice              *RemoteAdviceAudit // of RecordAdvicePush only
}

type RemoteCommandResult struct {
	Idempotent bool
	CloseNum   int
	FailNum    int
	UntilMS    int64
	Submitted  bool
	// OrderIDs are the orders a command created or changed, when the order manager knows them at once.
	OrderIDs []int64
	// Alignment is the outcome of RemoteActionAlignExchange.
	Alignment *exacct.Alignment
	// Rejected is the reason code of an entry the order manager dropped: nothing was placed.
	Rejected string
	// PositionMode is the exchange account's mode after RemoteActionSetPositionMode, PositionModeBefore the mode before.
	PositionMode, PositionModeBefore string
	Notifications                    []notify.NotificationTestResult
}

// NewRemoteCommandKey is the idempotency/rate-limit key of a command by the given identity.
func NewRemoteCommandKey(source, actor, account, action, key string) RemoteCommandKey {
	return RemoteCommandKey{source, actor, account, action, key}
}

type RemoteCommandKey struct {
	source, actor, account, action, key string
}

type RemoteCommandOutcome struct {
	payload [32]byte
	Result  RemoteCommandResult
	Err     *errs.Error
}

type RemoteCommandService struct {
	Deps    *biz.RuntimeDeps
	Audit   *remoteAuditWriter
	Mu      sync.Mutex
	Seen    map[RemoteCommandKey]RemoteCommandOutcome
	pending map[RemoteCommandKey][32]byte
	lastHit map[string]time.Time
	Now     func() time.Time
	jobsMu  sync.Mutex
	jobs    map[remoteJobKey]*remoteJobState
	scripts RemoteScriptController
	actions *registry.Registry[string, remoteAction]
	// realApprovals is set by the API layer only when allow_real_account and every prerequisite hold.
	realApprovals atomic.Bool
	// notifyTestBatch admits one settings-page notification test at a time (TryLock).
	notifyTestBatch sync.Mutex
}

// SetRealAccountApprovals opens the approval dispatch path to a real (non dry_run) account. Default closed.
func (s *RemoteCommandService) SetRealAccountApprovals(on bool) { s.realApprovals.Store(on) }

// approvalEnvOK reports whether approved MCP commands may be dispatched here: always on dry_run, and on a
// real account only when explicitly enabled and this runtime trades exactly one account (a process with
// several accounts runs one runtime per account).
func (s *RemoteCommandService) approvalEnvOK() bool {
	if s.Deps.Core == nil {
		return false
	}
	if s.Deps.Core.EnvKind() == core.EnvDryRun && !s.Deps.Core.IsReal() {
		return true
	}
	if !s.realApprovals.Load() {
		return false
	}
	tradable := 0
	for _, acc := range s.Deps.AccountConfigs() {
		if acc != nil && !acc.NoTrade {
			tradable++
		}
	}
	return tradable == 1
}

// NewRemoteCommandService is the only constructor: a service
// always owns the dependencies of exactly one runtime and never reads
// process-wide accounts, order managers, strategy registries or clocks.
func NewRemoteCommandService(deps *biz.RuntimeDeps) *RemoteCommandService {
	service := &RemoteCommandService{
		Deps:    deps,
		Seen:    make(map[RemoteCommandKey]RemoteCommandOutcome),
		pending: make(map[RemoteCommandKey][32]byte),
		lastHit: make(map[string]time.Time),
		Now:     time.Now,
		jobs:    make(map[remoteJobKey]*remoteJobState),
		actions: newRemoteActionTable(),
	}
	if deps.Config != nil {
		path := remoteAuditPathForConfig(deps.Config.DataDir(), deps.ConfigView())
		service.Audit = GetRemoteAuditWriter(deps.Trading, deps.Core, path)
	}
	return service
}

func (s *RemoteCommandService) Run(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	return s.RunWithBotClose(cmd, false)
}

// remoteAction is one row of the remote command table: the handler that runs the action and, for actions that
// accept an idempotency key, the digest of the payload a replay must repeat unchanged.
type remoteAction struct {
	run    func(s *RemoteCommandService, cmd RemoteCommand, botClose bool) (*RemoteCommandResult, *errs.Error)
	digest func(cmd RemoteCommand, botClose bool) ([32]byte, *errs.Error) // nil: no payload comparison
}

func closePayloadDigest(cmd RemoteCommand, botClose bool) ([32]byte, *errs.Error) {
	encoded, _ := json.Marshal(struct {
		OrderID   int64
		All       bool
		Confirmed bool
		ExitTag   string
		BotOrders bool
	}{cmd.OrderID, cmd.All, cmd.Confirmed, cmd.ExitTag, botClose})
	return sha256.Sum256(encoded), nil
}

func jobPayloadDigest(cmd RemoteCommand, _ bool) ([32]byte, *errs.Error) {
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
		return [32]byte{}, errs.NewMsg(errs.CodeParamInvalid, "invalid command payload")
	}
	return sha256.Sum256(encoded), nil
}

func scriptDigest(cmd RemoteCommand, _ bool) ([32]byte, *errs.Error) {
	return scriptPayloadDigest(cmd), nil
}

// newRemoteActionTable builds the command table; the key is the RemoteCommand.Action name.
func newRemoteActionTable() *registry.Registry[string, remoteAction] {
	t := registry.New[string, remoteAction]("remote command")
	plain := func(fn func(*RemoteCommandService, RemoteCommand) (*RemoteCommandResult, *errs.Error)) func(*RemoteCommandService, RemoteCommand, bool) (*RemoteCommandResult, *errs.Error) {
		return func(s *RemoteCommandService, cmd RemoteCommand, _ bool) (*RemoteCommandResult, *errs.Error) {
			return fn(s, cmd)
		}
	}
	t.MustRegister(RemoteActionCloseOrder, remoteAction{run: (*RemoteCommandService).runClose, digest: closePayloadDigest})
	t.MustRegister(RemoteActionTradingSwitch, remoteAction{run: plain((*RemoteCommandService).runTradingSwitch)})
	t.MustRegister(RemoteActionForceEnter, remoteAction{run: plain((*RemoteCommandService).runForceEnter), digest: jobPayloadDigest})
	t.MustRegister(RemoteActionSetJobParams, remoteAction{run: plain((*RemoteCommandService).runJobControl), digest: jobPayloadDigest})
	t.MustRegister(RemoteActionSetJobEnabled, remoteAction{run: plain((*RemoteCommandService).runJobControl), digest: jobPayloadDigest})
	t.MustRegister(RemoteActionSetEntryPause, remoteAction{run: plain((*RemoteCommandService).runEntryPause), digest: jobPayloadDigest})
	t.MustRegister(RemoteActionSetPositionMode, remoteAction{run: plain((*RemoteCommandService).runPositionMode), digest: positionModeDigest})
	t.MustRegister(RemoteActionUnfreezeRisk, remoteAction{run: plain((*RemoteCommandService).runUnfreezeRisk)})
	t.MustRegister(RemoteActionAlignExchange, remoteAction{run: plain((*RemoteCommandService).runAlignExchange)})
	t.MustRegister(RemoteActionTestNotifications, remoteAction{run: plain((*RemoteCommandService).runNotificationTest)})
	for _, name := range []string{RemoteActionScriptActivate, RemoteActionScriptDisable, RemoteActionScriptRollback} {
		t.MustRegister(name, remoteAction{run: plain((*RemoteCommandService).runScriptControl), digest: scriptDigest})
	}
	for _, name := range []string{RemoteActionScriptEnter, RemoteActionScriptExit, RemoteActionScriptSetStop} {
		t.MustRegister(name, remoteAction{run: plain((*RemoteCommandService).runScriptIntent), digest: scriptDigest})
	}
	t.Freeze()
	return t
}

// run is validate -> admit (idempotency, rate limit) -> approve -> execute -> record.
func (s *RemoteCommandService) RunWithBotClose(cmd RemoteCommand, botClose bool) (*RemoteCommandResult, *errs.Error) {
	if err := s.validateCommand(&cmd); err != nil {
		return nil, err
	}
	action, known := s.actions.Lookup(cmd.Action)
	hasIdempotency := s.resolveIdempotency(&cmd)
	key := RemoteCommandKey{cmd.Source, cmd.commandPrincipal(), cmd.Account, cmd.Action, cmd.Idempotency}
	var payload [32]byte
	if hasIdempotency && known && action.digest != nil {
		var err *errs.Error
		if payload, err = action.digest(cmd, botClose); err != nil {
			return nil, err
		}
	}
	if res, err, done := s.admit(cmd, &key, payload, hasIdempotency); done {
		return res, err
	}
	if hasIdempotency {
		defer func() {
			s.Mu.Lock()
			delete(s.pending, key)
			s.Mu.Unlock()
		}()
	}
	if cmd.Approval != nil {
		if err := cmd.Approval.check(); err != nil {
			s.Mu.Lock()
			s.auditLocked(cmd, "rejected", nil, err)
			s.Mu.Unlock()
			return nil, err
		}
	}
	var res *RemoteCommandResult
	var err *errs.Error
	if known {
		res, err = action.run(s, cmd, botClose)
	} else {
		err = errs.NewMsg(errs.CodeParamInvalid, "invalid remote action: %s", cmd.Action)
	}
	s.record(cmd, key, payload, hasIdempotency, res, err)
	return res, err
}

func (s *RemoteCommandService) reject(cmd RemoteCommand, err *errs.Error) *errs.Error {
	s.Mu.Lock()
	s.auditLocked(cmd, "rejected", nil, err)
	s.Mu.Unlock()
	return err
}

// validateCommand checks the envelope, the kill switch and the account.
func (s *RemoteCommandService) validateCommand(cmd *RemoteCommand) *errs.Error {
	if cmd.Source == RemoteSourceMCP && cmd.Approval == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "server approval required")
	}
	if cmd.Source == "" || cmd.Action == "" || cmd.Account == "" {
		return errs.NewMsg(errs.CodeParamRequired, "source/action/account required")
	}
	if cmd.Actor == "" {
		cmd.Actor = cmd.Source
	}
	if err := CheckKillSwitch(s.Deps.Kill, cmd.Source); err != nil {
		return s.reject(*cmd, err)
	}
	if err := s.checkAccount(cmd.Account); err != nil {
		return s.reject(*cmd, err)
	}
	return nil
}

// resolveIdempotency fills the default idempotency key and reports whether the command is replay-protected.
func (s *RemoteCommandService) resolveIdempotency(cmd *RemoteCommand) bool {
	if isScriptAction(cmd.Action) && cmd.Idempotency == "" {
		cmd.Idempotency = s.ScriptDefaultKey(*cmd)
	}
	has := cmd.Idempotency != "" || (cmd.Action == RemoteActionCloseOrder && cmd.OrderID > 0)
	if has && cmd.Idempotency == "" {
		cmd.Idempotency = cmd.defaultKey()
	}
	return has
}

// admit applies the idempotency replay/in-progress checks and the rate limit, then marks the key pending.
// done is true when the command was answered without running (replay, conflict, in progress, rate limited).
func (s *RemoteCommandService) admit(cmd RemoteCommand, key *RemoteCommandKey, payload [32]byte, hasIdempotency bool) (res *RemoteCommandResult, err *errs.Error, done bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if hasIdempotency {
		outcome, seen := s.Seen[*key]
		pending, inProgress := s.pending[*key]
		if seen && outcome.payload != payload || inProgress && pending != payload {
			err := errs.NewMsg(errs.CodeParamInvalid, "idempotency key already used with a different payload")
			s.auditLocked(cmd, "rejected", nil, err)
			return nil, err, true
		}
		if seen {
			s.auditLocked(cmd, "idempotent", &outcome.Result, outcome.Err)
			cp := outcome.Result
			cp.Notifications = slices.Clone(cp.Notifications)
			cp.Idempotent = true
			return &cp, outcome.Err, true
		}
		if inProgress {
			// the same command is still executing; never run it twice concurrently
			s.auditLocked(cmd, "in_progress", nil, nil)
			return nil, errs.NewMsg(core.ErrOutOfResource, "remote command already in progress"), true
		}
	}
	now := s.Now()
	rateKey, minGap := cmd.rateLimit()
	if last, ok := s.lastHit[rateKey]; minGap > 0 && ok && now.Sub(last) < minGap {
		s.auditLocked(cmd, "rate_limited", nil, nil)
		return nil, errs.NewMsg(core.ErrOutOfResource, "remote command rate limited"), true
	}
	if minGap > 0 {
		s.lastHit[rateKey] = now
	}
	if hasIdempotency {
		// Web callers can pass strings backed by a pooled request buffer.
		key.actor = strings.Clone(key.actor)
		key.account = strings.Clone(key.account)
		key.key = strings.Clone(key.key)
		s.pending[*key] = payload
	}
	return nil, nil, false
}

// record caches the outcome of an idempotent command and writes the audit row.
func (s *RemoteCommandService) record(cmd RemoteCommand, key RemoteCommandKey, payload [32]byte, hasIdempotency bool, res *RemoteCommandResult, err *errs.Error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if hasIdempotency && res != nil && (err == nil || res.Submitted || cmd.Action == RemoteActionCloseOrder) {
		// Close results start at the dispatch boundary. An error there can
		// follow submission even when the manager reports zero successes.
		cached := *res
		cached.Notifications = slices.Clone(cached.Notifications)
		s.Seen[key] = RemoteCommandOutcome{payload: payload, Result: cached, Err: err}
	}
	if err == nil {
		s.auditLocked(cmd, "ok", res, nil)
	} else {
		s.auditLocked(cmd, "error", res, err)
	}
}

func (cmd RemoteCommand) commandPrincipal() string {
	if cmd.Principal != "" {
		return cmd.Principal
	}
	return cmd.Actor
}

func (s *RemoteCommandService) checkAccount(account string) *errs.Error {
	cfg := s.Deps.AccountConfigs()[account]
	if cfg == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "account invalid: %s", account)
	}
	if cfg.NoTrade {
		return errs.NewMsg(errs.CodeParamInvalid, "account no trade permission: %s", account)
	}
	return nil
}

func (s *RemoteCommandService) runClose(cmd RemoteCommand, botClose bool) (*RemoteCommandResult, *errs.Error) {
	if cmd.Approval != nil {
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
	if s.Deps.Core == nil || s.Deps.Clock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime core and clock are required")
	}
	nowMS := s.Deps.Clock.TimeMS
	if cmd.Enable {
		s.Deps.Core.SetNoEnterUntil(cmd.Account, 0)
	} else {
		untilMS = cmd.UntilMS
		if untilMS == 0 {
			untilMS = nowMS() + int64(cmd.DisableHours)*3600*1000
		}
		s.Deps.Core.SetNoEnterUntil(cmd.Account, untilMS)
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
		if cmd.PositionMode != "" {
			fields = append(fields, zap.String("position_mode", cmd.PositionMode))
		}
		if res != nil && res.PositionModeBefore != "" {
			fields = append(fields, zap.String("position_mode_before", res.PositionModeBefore), zap.String("position_mode_after", res.PositionMode))
		}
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
	_ = s.AppendRemoteAudit(cmd, status, res, err)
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

func (s *RemoteCommandService) CloseOrders(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if cmd.ExitTag == "" {
		cmd.ExitTag = core.ExitTagUserExit
	}
	cmd.Action = RemoteActionCloseOrder
	return s.RunWithBotClose(cmd, true)
}

func (s *RemoteCommandService) prepareBotClose(cmd RemoteCommand) (func() (int, int, *errs.Error), *errs.Error) {
	req := &strat.ExitReq{Tag: cmd.ExitTag, Force: true}
	if s.Deps.Orders == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	openOrders, lock := s.Deps.Orders.GetOpenODs(cmd.Account)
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
	if s.Deps.Trading == nil || s.Deps.Trading.OrderManager(cmd.Account) == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "order manager is not initialized: %s", cmd.Account)
	}
	return func() (int, int, *errs.Error) {
		return biz.CloseAccOrders(s.Deps.Trading, cmd.Account, orders, req)
	}, nil
}
