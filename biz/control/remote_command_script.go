package control

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// Script actions share the remote command service (idempotency, rate limit,
// audit) with manual operations. Activate/Disable/Rollback control the live
// signal runner; Enter/Exit carry trade INTENTS produced by a script and are
// executed only after the pre-authorization checks below.
const (
	RemoteActionScriptActivate = "script_activate"
	RemoteActionScriptDisable  = "script_disable"
	RemoteActionScriptRollback = "script_rollback"
	RemoteActionScriptEnter    = "script_enter"
	RemoteActionScriptExit     = "script_exit"
	RemoteActionScriptSetStop  = "script_set_stop" // not served yet

	// RemoteSourceScript marks commands emitted by the signal runner itself.
	RemoteSourceScript = "script"

	// control actions are limited per script; intents are not rate limited here
	// (idempotent CommandID plus the runner's per-run cap bound them).
	RemoteScriptControlGap = 100 * time.Millisecond
)

// RemoteScript is the payload of every script action.
type RemoteScript struct {
	ID           string              `json:"id"`
	Hash         string              `json:"hash,omitempty"` // version hash the caller reviewed
	Pairs        []string            `json:"pairs,omitempty"`
	TimeFrames   []string            `json:"timeframes,omitempty"`
	Cron         string              `json:"cron,omitempty"`
	Capabilities []script.Capability `json:"capabilities,omitempty"`
	Carrier      string              `json:"carrier,omitempty"` // strategy job that carries entries/exits
	MaxCost      float64             `json:"max_cost,omitempty"`

	// intents
	Event    string  `json:"event,omitempty"` // bar open ms or cron fire ms
	Seq      int     `json:"seq,omitempty"`
	Symbol   string  `json:"symbol,omitempty"`
	Side     string  `json:"side,omitempty"`
	Cost     float64 `json:"cost,omitempty"`
	Limit    float64 `json:"limit,omitempty"`
	StopLoss float64 `json:"stop_loss,omitempty"`
	// see RemoteEntry
	StopLossPct   float64 `json:"stop_loss_pct,omitempty"`
	TakeProfit    float64 `json:"take_profit,omitempty"`
	TakeProfitPct float64 `json:"take_profit_pct,omitempty"`
	// not served yet: an intent that sets one of these is refused
	OrderID   int64   `json:"order_id,omitempty,string"`
	StopPrice float64 `json:"stop_price,omitempty"`
	Leverage  float64 `json:"leverage,omitempty"`
	CommandID string  `json:"command_id,omitempty"`
}

// RemoteScriptInfo describes one enabled script for Telegram/Web/MCP.
type RemoteScriptInfo struct {
	ID           string              `json:"id"`
	Hash         string              `json:"hash"`
	Version      int                 `json:"version"`
	Account      string              `json:"account,omitempty"`
	Pairs        []string            `json:"pairs,omitempty"`
	TimeFrames   []string            `json:"timeframes,omitempty"`
	Cron         string              `json:"cron,omitempty"`
	Capabilities []script.Capability `json:"capabilities,omitempty"`
	Carrier      string              `json:"carrier,omitempty"`
	MaxCost      float64             `json:"max_cost,omitempty"`
	Confirmed    bool                `json:"confirmed"`
	CanTrade     bool                `json:"can_trade"`
	TradeNote    string              `json:"trade_note,omitempty"`
	Runs         int64               `json:"runs"`
	Failures     int64               `json:"failures"`
	Notices      int64               `json:"notices"`
	Intents      int64               `json:"intents"`
	Blocked      int64               `json:"blocked_intents"`
	LastRunMS    int64               `json:"last_run_ms,omitempty"`
	LastOK       bool                `json:"last_ok"`
	LastErr      string              `json:"last_error,omitempty"`
}

// RemoteScriptController is implemented by the live signal runner wiring.
type RemoteScriptController interface {
	// Info returns the enabled script, if any.
	Info(id string) (RemoteScriptInfo, bool)
	// List returns every enabled script, sorted by id.
	List() []RemoteScriptInfo
	// Generation changes after every successful state change of id, so a
	// default idempotency key never replays an outdated outcome.
	Generation(id string) int64
	// Activate enables version Hash (empty: latest) of id with the given run
	// configuration, hot-swapping a running version.
	Activate(req RemoteScript, account, actor string, confirmed bool) (RemoteScriptInfo, error)
	Disable(id string) error
	Rollback(id string) (RemoteScriptInfo, error)
}

// SetScriptController binds the signal runner to this service.
func (s *RemoteCommandService) SetScriptController(c RemoteScriptController) {
	s.Mu.Lock()
	s.scripts = c
	s.Mu.Unlock()
}

// scriptBinding holds the runtime's signal runner, so every RemoteCommandService of that runtime reaches the same
// controller without being constructed after it.
type ScriptBinding struct {
	mu sync.Mutex
	c  RemoteScriptController
}

func (b *ScriptBinding) set(c RemoteScriptController) {
	b.mu.Lock()
	b.c = c
	b.mu.Unlock()
}

func (b *ScriptBinding) Get() RemoteScriptController {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.c
}

// BindScriptController attaches c to the runtime owning trading and returns the function that detaches it.
func BindScriptController(trading *biz.TradingState, c RemoteScriptController) (unbind func()) {
	if trading == nil {
		return func() {}
	}
	b := biz.SlotOf[ScriptBinding](trading).Ensure()
	b.set(c)
	return func() {
		b.mu.Lock()
		if b.c == c {
			b.c = nil
		}
		b.mu.Unlock()
	}
}

func (s *RemoteCommandService) ScriptController() RemoteScriptController {
	s.Mu.Lock()
	own := s.scripts
	s.Mu.Unlock()
	if own != nil {
		return own
	}
	if s.Deps == nil || s.Deps.Trading == nil {
		return nil
	}
	return biz.SlotOf[ScriptBinding](s.Deps.Trading).Ensure().Get()
}

func isScriptAction(action string) bool {
	switch action {
	case RemoteActionScriptActivate, RemoteActionScriptDisable, RemoteActionScriptRollback,
		RemoteActionScriptEnter, RemoteActionScriptExit:
		return true
	}
	return false
}

// rateLimit returns the rate-limit bucket and the minimum gap between two
// calls. Script control actions are limited per script (not per action type),
// so an Agent can update several scripts back to back; intents are unlimited.
func (cmd RemoteCommand) rateLimit() (string, time.Duration) {
	base := cmd.Source + ":" + cmd.commandPrincipal() + ":" + cmd.Action
	if !isScriptAction(cmd.Action) {
		return base, time.Second
	}
	switch cmd.Action {
	case RemoteActionScriptEnter, RemoteActionScriptExit:
		return base, 0
	}
	id := ""
	if cmd.Script != nil {
		id = cmd.Script.ID
	}
	return base + ":" + id, RemoteScriptControlGap
}

// scriptPayloadDigest is stable for identical requests.
func scriptPayloadDigest(cmd RemoteCommand) [32]byte {
	encoded, _ := json.Marshal(struct {
		Script    *RemoteScript
		Confirmed bool
	}{cmd.Script, cmd.Confirmed})
	return sha256.Sum256(encoded)
}

// scriptDefaultKey is id + version hash (+ action, + generation for control
// actions). Intents carry their CommandID (script/hash/event/seq).
func (s *RemoteCommandService) ScriptDefaultKey(cmd RemoteCommand) string {
	sc := cmd.Script
	if sc == nil {
		return ""
	}
	switch cmd.Action {
	case RemoteActionScriptEnter, RemoteActionScriptExit:
		return sc.CommandID
	}
	var gen int64
	if c := s.ScriptController(); c != nil {
		gen = c.Generation(sc.ID)
	}
	return fmt.Sprintf("script:%s:%s:%s:%d", sc.ID, sc.Hash, cmd.Action, gen)
}

// ScriptAccountMode describes how script trading would behave on account.
// readOnly covers accounts without an order manager and hub-managed
// (takeover) accounts; they never trade for scripts.
func (s *RemoteCommandService) ScriptAccountMode(account string) (real, dry, readOnly bool) {
	real, dry = s.scriptEnvFlags(account)
	mgr, err := s.remoteOrderManager(account)
	if err != nil || s.checkAccount(account) != nil {
		return real, dry, true
	}
	k, ok := mgr.(accountpkg.KindedMgr)
	return real, dry, ok && k.AccountKind() == accountpkg.AccountHub
}

func (s *RemoteCommandService) scriptEnvFlags(account string) (real, dry bool) {
	if s.Deps.Core == nil {
		// Without a runtime core the most restrictive (real account) rules apply.
		return true, false
	}
	return s.Deps.Core.IsReal(), s.Deps.Core.EnvKind() == core.EnvDryRun
}

// scriptTradeBlock reports why script trading is not allowed on account for
// this script version, or "". It is enforced here as well as in the runner, so
// a forged command cannot bypass it. On a real account the pre-authorization
// guard decides (allow_real_account, kill switch, a valid rule for hash);
// per-intent limits are checked again for every intent in runScriptIntent.
func (s *RemoteCommandService) scriptTradeBlock(account, scriptName, hash string) string {
	real, dry, readOnly := s.ScriptAccountMode(account)
	if readOnly {
		return "read-only, takeover or no-trade account"
	}
	if real {
		return ScriptPreAuthOf(s.Deps.Trading).RealTradeBlock(account, scriptName, hash)
	}
	d := script.Confirm(script.Operation{
		Kind: script.OpRunEffects, Slot: script.SlotSignal, Capabilities: []script.Capability{script.CapTrade},
		LiveAccount: real, DryRunEnv: dry,
	})
	if d.Blocked {
		return d.BlockedWhy
	}
	return ""
}

func (s *RemoteCommandService) runScriptControl(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	sc := cmd.Script
	if sc == nil || sc.ID == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "script id required")
	}
	ctl := s.ScriptController()
	if ctl == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "script runner is not available in this runtime")
	}
	switch cmd.Action {
	case RemoteActionScriptDisable:
		// Disabling is never blocked or confirmed: it only removes capability.
		if err := ctl.Disable(sc.ID); err != nil {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "disable script: %v", err)
		}
		return &RemoteCommandResult{}, nil
	case RemoteActionScriptRollback:
		info, ok := ctl.Info(sc.ID)
		if !ok {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "script is not enabled: %s", sc.ID)
		}
		if err := s.scriptConfirm(cmd, script.OpRollback, info.Capabilities, true); err != nil {
			return nil, err
		}
		if _, err := ctl.Rollback(sc.ID); err != nil {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "rollback script: %v", err)
		}
		return &RemoteCommandResult{}, nil
	}
	// activate
	if len(sc.Pairs) == 0 && sc.Cron == "" && len(sc.TimeFrames) == 0 {
		return nil, errs.NewMsg(errs.CodeParamRequired, "pairs/timeframes or cron required")
	}
	if slices.Contains(sc.Capabilities, script.CapTrade) {
		if reason := s.scriptTradeBlock(cmd.Account, sc.ID, sc.Hash); reason != "" {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "script trade blocked: %s", reason)
		}
		if sc.Carrier == "" || sc.MaxCost <= 0 {
			return nil, errs.NewMsg(errs.CodeParamRequired, "trade scripts need carrier strategy and max_cost")
		}
	}
	_, replacing := ctl.Info(sc.ID)
	if err := s.scriptConfirm(cmd, script.OpActivate, sc.Capabilities, replacing); err != nil {
		return nil, err
	}
	if _, err := ctl.Activate(*sc, cmd.Account, cmd.Actor, cmd.Confirmed); err != nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "activate script: %v", err)
	}
	return &RemoteCommandResult{}, nil
}

func (s *RemoteCommandService) scriptConfirm(cmd RemoteCommand, kind string, caps []script.Capability, replacing bool) *errs.Error {
	hash := ""
	if cmd.Script != nil {
		hash = cmd.Script.Hash
	}
	return s.scriptConfirmFor(cmd, kind, caps, replacing, hash)
}

// scriptConfirmFor applies the confirmation policy; on a real account a valid
// pre-authorization rule for hash turns "blocked" into "needs confirmation".
func (s *RemoteCommandService) scriptConfirmFor(cmd RemoteCommand, kind string, caps []script.Capability, replacing bool, hash string) *errs.Error {
	real, dry := s.scriptEnvFlags(cmd.Account)
	op := script.Operation{
		Kind: kind, Slot: script.SlotSignal, Capabilities: caps, LiveAccount: real, DryRunEnv: dry, Replacing: replacing,
	}
	if real && cmd.Script != nil {
		if g := ScriptPreAuthOf(s.Deps.Trading); g != nil && g.Paused() == "" {
			ids, summary := g.ScriptPreAuthSummary(cmd.Account, cmd.Script.ID, hash)
			op.PreAuthorized, op.PreAuthSummary = len(ids) > 0, summary
		}
	}
	d := script.Confirm(op)
	if d.Blocked {
		return errs.NewMsg(errs.CodeParamInvalid, "script operation blocked: %s", d.BlockedWhy)
	}
	if d.Required && !cmd.Confirmed {
		s.sendScriptPreview(cmd, kind, caps, d)
		return errs.NewMsg(errs.CodeParamInvalid, "script operation requires confirmation: %s", strings.Join(d.Reasons, "; "))
	}
	return nil
}

// sendScriptPreview tells the owner (Telegram and other channels) that an
// operation is waiting for confirmation. Telegram has no approval primitive,
// so the text only points to Web/MCP; nothing is executed from the channel.
func (s *RemoteCommandService) sendScriptPreview(cmd RemoteCommand, kind string, caps []script.Capability, d script.ConfirmDecision) {
	sc := cmd.Script
	if sc == nil || cmd.Source == RemoteSourceScript {
		return
	}
	capText := make([]string, len(caps))
	for i, c := range caps {
		capText[i] = string(c)
	}
	hash := sc.Hash
	if len(hash) > 8 {
		hash = hash[:8]
	}
	msg := map[string]interface{}{
		"type": notify.MsgTypeScriptNotify, "account": cmd.Account, "script": sc.ID, "version": "?", "hash": hash,
		"symbol": strings.Join(sc.Pairs, ","), "timeframe": strings.Join(sc.TimeFrames, ","), "level": "warn",
		"text": fmt.Sprintf("%s needs confirmation (%s). capabilities: %s. Confirm in Web or MCP; Telegram cannot approve.",
			kind, strings.Join(d.Reasons, "; "), strings.Join(capText, ",")),
		"extra": "",
	}
	notify.SendMap(s.Deps.Context(), s.Deps.Notifications, msg)
}

func (s *RemoteCommandService) runScriptIntent(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	sc := cmd.Script
	if sc == nil || sc.ID == "" || sc.Symbol == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "script intent needs script id and symbol")
	}
	if cmd.Source != RemoteSourceScript {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "script intents can only come from the signal runner")
	}
	if sc.Carrier == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "carrier strategy required")
	}
	if sc.OrderID != 0 || sc.StopPrice != 0 || sc.Leverage != 0 {
		return nil, errs.NewMsg(errs.CodeNotSupport, "script intents do not support order_id, stop_price or leverage yet")
	}
	real, _ := s.scriptEnvFlags(cmd.Account)
	if reason := s.scriptTradeBlock(cmd.Account, sc.ID, sc.Hash); reason != "" {
		s.noteScriptDenied(cmd, "script trade blocked: "+reason)
		return nil, errs.NewMsg(errs.CodeParamInvalid, "script trade blocked: %s", reason)
	}
	// Confirmed carries the activation confirmation; run_effects with trade
	// always requires it.
	if err := s.scriptConfirmFor(cmd, script.OpRunEffects, []script.Capability{script.CapTrade}, false, sc.Hash); err != nil {
		return nil, err
	}
	var resv *ScriptReservation
	if real {
		// Every intent is checked against the rule limits; the quota is
		// reserved here and released if the order is not queued.
		intent := script.Intent{Action: "enter", Symbol: sc.Symbol, Side: sc.Side}
		if cmd.Action == RemoteActionScriptExit {
			intent.Action = "exit"
		}
		var derr error
		resv, derr = ScriptPreAuthOf(s.Deps.Trading).CheckIntent(intent, cmd.Account, sc.ID, sc.Hash, sc.Cost, sc.Carrier)
		if derr != nil {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "script trade blocked: %s", derr.Error())
		}
	}
	res, err := s.runScriptIntentChecked(cmd)
	if err != nil || res == nil || !res.Submitted && cmd.Action != RemoteActionScriptExit {
		resv.Release()
	}
	return res, err
}

// noteScriptDenied tells the owner a script intent was refused.
func (s *RemoteCommandService) noteScriptDenied(cmd RemoteCommand, text string) {
	if cmd.Script == nil {
		return
	}
	msg := map[string]interface{}{
		"type": notify.MsgTypeScriptNotify, "account": cmd.Account, "script": cmd.Script.ID, "version": "?",
		"hash": shortScriptHash(cmd.Script.Hash), "symbol": cmd.Script.Symbol, "timeframe": "", "level": "warn", "text": text, "extra": "",
	}
	notify.SendMap(s.Deps.Context(), s.Deps.Notifications, msg)
}

func (s *RemoteCommandService) runScriptIntentChecked(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	sc := cmd.Script
	if cmd.Action == RemoteActionScriptExit {
		return s.runScriptExit(cmd)
	}
	if sc.Side != "long" && sc.Side != "short" {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "side must be long or short")
	}
	if sc.MaxCost > 0 && sc.Cost > sc.MaxCost {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "intent cost exceeds the activation max_cost")
	}
	jobID, ok := s.scriptCarrierJob(cmd.Account, sc.Symbol, sc.Carrier)
	if !ok {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "no %s strategy task for %s", sc.Carrier, sc.Symbol)
	}
	enter := cmd
	enter.Job = jobID
	enter.Entry = RemoteEntry{Side: sc.Side, Cost: sc.Cost, Limit: sc.Limit, StopLoss: sc.StopLoss,
		StopLossPct: sc.StopLossPct, TakeProfit: sc.TakeProfit, TakeProfitPct: sc.TakeProfitPct}
	enter.Confirmed = true // checked above; runForceEnter needs the flag
	return s.runForceEnter(enter)
}

// scriptCarrierJob picks the strategy task that carries script orders: the
// named strategy on the symbol, lowest timeframe key first for determinism.
func (s *RemoteCommandService) scriptCarrierJob(account, symbol, strategy string) (RemoteJobID, bool) {
	var keys []strat.EnvKey
	jobs := s.remoteJobs(account)
	for key, byStrat := range jobs {
		if job := byStrat[strategy]; job != nil && job.Ins != nil && job.Ins.Symbol == symbol && job.Strat != nil {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return RemoteJobID{}, false
	}
	slices.SortFunc(keys, func(a, b strat.EnvKey) int {
		if c := cmp.Compare(a.TF, b.TF); c != 0 {
			return c
		}
		return cmp.Compare(a.Sid, b.Sid)
	})
	job := jobs[keys[0]][strategy]
	return RemoteJobID{Pair: symbol, Sid: job.Ins.ID, TF: job.TimeFrame, Strategy: strategy}, true
}

func (s *RemoteCommandService) runScriptExit(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	sc := cmd.Script
	ids, err := s.scriptOpenOrderIDs(cmd.Account, sc.Symbol, sc.Carrier, sc.Side)
	if err != nil {
		return nil, err
	}
	res := &RemoteCommandResult{}
	var lastErr *errs.Error
	for _, id := range ids {
		exec, perr := s.prepareBotClose(RemoteCommand{Account: cmd.Account, OrderID: id, ExitTag: core.ExitTagUserExit})
		if perr != nil {
			res.FailNum++
			lastErr = perr
			continue
		}
		closed, failed, cerr := exec()
		res.CloseNum += closed
		res.FailNum += failed
		if cerr != nil {
			lastErr = cerr
		}
	}
	res.Submitted = res.CloseNum > 0
	return res, lastErr
}

func (s *RemoteCommandService) scriptOpenOrderIDs(account, symbol, strategy, side string) ([]int64, *errs.Error) {
	var orders []*ormo.InOutOrder
	if s.Deps.Orders == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	open, lock := s.Deps.Orders.GetOpenODs(account)
	lock.Lock()
	for _, od := range open {
		orders = append(orders, od)
	}
	lock.Unlock()
	var ids []int64
	for _, od := range orders {
		if od == nil || od.IOrder == nil || od.Status >= ormo.InOutStatusFullExit ||
			od.Symbol != symbol || od.Strategy != strategy {
			continue
		}
		if side != "" && od.Short != (side == "short") {
			continue
		}
		ids = append(ids, od.ID)
	}
	slices.Sort(ids)
	return ids, nil
}
