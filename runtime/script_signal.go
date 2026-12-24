package runtime

import (
	"context"
	"errors"
	"fmt"
	"math"

	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/notify"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/hosts"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/script/stratjs"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ScriptSignalOptions configures StartScriptSignal.
type ScriptSignalOptions struct {
	Registry *script.Registry
	// Store maps a reviewed version hash to a version number. Required for
	// activations that name a hash.
	Store script.Store
	// Dir keeps activations and ctx.state; default signal/ under config.ResolveScriptDir.
	Dir string
	// Activations, when set, is the store the runtimes of one process share; nil opens Dir/activations.json,
	// which is only right for a single account.
	Activations *scriptsignal.ActivationStore
	// Query overrides ctx.query; default: the orders and balance of the activation's account in this runtime.
	Query script.Querier
	// Send overrides notification delivery (default: the runtime session).
	Send func(map[string]interface{})
	// Runner overrides runner tuning (concurrency, timeouts, throttle). Env,
	// Clock, Reader, Notify, Intents, Failures, State and Scheduler are set here.
	Runner scriptsignal.Options
}

// ScriptSignal wires the signal runner into one live runtime. It implements
// control.RemoteScriptController and rpc.ScriptCommandProvider.
type ScriptSignal struct {
	deps    *biz.RuntimeDeps
	reg     *script.Registry
	store   script.Store
	runner  *scriptsignal.Runner
	rules   *ruleRunner
	acts    *scriptsignal.ActivationStore
	svc     *control.RemoteCommandService
	account string

	mu     sync.Mutex
	gen    map[string]int64
	unsub  func()
	unbind func()
	send   func(map[string]interface{})
	wg     sync.WaitGroup
	closed bool
}

// StartScriptSignal builds the signal runner of a runtime-bound trader, restores
// the enabled scripts and binds the remote-command and Telegram entry points.
// It stops with the trader. The enabled set survives restarts; the runner
// never fires for bars that closed before it started.
func StartScriptSignal(trader *LiveShell, opts ScriptSignalOptions) (*ScriptSignal, *errs.Error) {
	if trader == nil || opts.Registry == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "script signal requires a trader and a script registry")
	}
	deps := trader.RuntimeDependencies()
	if deps == nil || deps.Core == nil || deps.Markets.Len() == 0 || deps.Symbols == nil || deps.Config == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "script signal requires a runtime-bound trader")
	}
	dataDeps := deps.DataDeps()
	rest := exchangeRest(deps.Symbols.SymbolExchange, dataDeps.KlineOptions)
	newReader := func() script.DataReader {
		return hosts.NewDataReader(hosts.DataDeps{Runtime: dataDeps}, hosts.DataOptions{})
	}
	s, err := newScriptSignal(deps, opts, scriptSignalParts{
		clock: trader.currentTimeMS, scheduler: trader.schedulerForRun(),
		reader:  scriptsignal.NewBarReader(newReader, rest),
		history: scriptsignal.NewHistoryReader(newReader, rest),
		newData: newReader,
		// only the markets this runtime trades are served
		market: scriptsignal.NewMarketReader(func(q script.MarketQuery) banexg.Venue { return deps.Symbols.SymbolExchange(q.Symbol) }),
	})
	if err != nil {
		return nil, errs.New(core.ErrRunTime, err)
	}
	trader.registerShutdownStop(s.Stop)
	return s, nil
}

// scriptSignalParts are the runtime services the signal runner reads from; the
// tests replace them.
type scriptSignalParts struct {
	clock     func() int64
	scheduler sched.Scheduler
	reader    scriptsignal.BarReader
	newData   func() script.DataReader
	history   scriptsignal.BarReader // past windows for replay; nil: reader
	market    script.MarketReader    // nil: ctx.data.ticker/funding are unavailable
}

func newScriptSignal(deps *biz.RuntimeDeps, opts ScriptSignalOptions, p scriptSignalParts) (*ScriptSignal, error) {
	dir := opts.Dir
	if dir == "" {
		dir = filepath.Join(config.ResolveScriptDir(deps.Config.DataDir()), "signal")
	}
	acts := opts.Activations
	if acts == nil {
		var err error
		if acts, err = scriptsignal.OpenActivationStore(filepath.Join(dir, "activations.json")); err != nil {
			return nil, err
		}
	}
	s := &ScriptSignal{
		deps: deps, reg: opts.Registry, store: opts.Store, acts: acts, gen: map[string]int64{},
		svc: control.NewRemoteCommandService(deps), account: deps.DefaultAccount,
	}
	s.send = opts.Send
	if s.send == nil && deps.Notifications != nil {
		s.send = func(msg map[string]interface{}) { notify.SendMap(deps.Context(), deps.Notifications, msg) }
	}
	ropt := opts.Runner
	ropt.Clock = p.clock
	ropt.EnvFor = s.envFor
	ropt.Reader = p.reader
	ropt.NewData = p.newData
	ropt.Query = opts.Query
	if opts.Query == nil {
		ropt.QueryFor = func(a scriptsignal.Activation) script.Querier { return scriptAccountQuerier(deps, s.accountOf(a)) }
	}
	ropt.Indicators = stratjs.BarsTA
	ropt.KV = scriptsignal.NewFileKVStore(filepath.Join(dir, "kv"))
	ropt.Notify = s.notify
	ropt.Intents = scriptIntentSink{s}
	ropt.Failures = registryFailures{opts.Registry}
	ropt.State = scriptsignal.NewFileStateStore(filepath.Join(dir, "state"))
	ropt.Scheduler = p.scheduler
	ropt.Confirm = script.Confirm
	if ropt.PreAuth == nil {
		ropt.PreAuth = s.preAuthorized
	}
	if ropt.Paused == nil {
		ropt.Paused = func() string { return control.ScriptPreAuthOf(deps.Trading).KillSwitchPaused() }
	}
	ropt.OnRollback = s.syncAll
	ropt.Market = p.market
	runner, err := scriptsignal.New(ropt)
	if err != nil {
		return nil, err
	}
	s.runner = runner
	s.unsub = opts.Registry.Subscribe(s.onSwap)
	s.unbind = control.BindScriptController(deps.Trading, s)
	if deps.ScriptCommands != nil {
		deps.ScriptCommands.SetScripts(s)
	}
	s.restore()
	// a broken rule directory must not stop trading: no rule runs and the rule API reports them unavailable
	if err := s.startRules(dir, opts.Runner, p); err != nil {
		log.Error("script rules: cannot start the rule host", zap.String("account", s.account), zap.Error(err))
	}
	return s, nil
}

// Stop detaches the entry points, stops every script and waits for goroutines.
func (s *ScriptSignal) Stop() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.unsub()
	s.unbind()
	if s.deps.ScriptCommands != nil {
		s.deps.ScriptCommands.SetScripts(nil)
	}
	s.runner.Stop()
	if s.rules != nil {
		s.rules.stop()
	}
	s.wg.Wait()
}

func (s *ScriptSignal) spawn(fn func()) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.wg.Add(1)
	s.mu.Unlock()
	goroutine.Go(s.deps.Context(), "runtime.ScriptSignal.spawn", func() {
		defer s.wg.Done()
		fn()
	})
}

func (s *ScriptSignal) accountOf(a scriptsignal.Activation) string {
	if a.Account != "" {
		return a.Account
	}
	return s.account
}

// own returns the activation of id when this runtime's account owns it. Every runtime of a multi-account process
// shares the registry and the activation file, and each activation runs in its own account's runtime only.
func (s *ScriptSignal) own(id string) (scriptsignal.Activation, bool) {
	a, ok := s.acts.Get(id)
	return a, ok && a.Account == s.account
}

func (s *ScriptSignal) ownAll() map[string]scriptsignal.Activation {
	all := s.acts.All()
	maps.DeleteFunc(all, func(_ string, a scriptsignal.Activation) bool { return a.Account != s.account })
	return all
}

func (s *ScriptSignal) envFor(a scriptsignal.Activation) scriptsignal.Env {
	real, dry, readOnly := s.svc.ScriptAccountMode(s.accountOf(a))
	testnet := s.deps.Core != nil && s.deps.Core.EnvKind() == core.EnvTest
	return scriptsignal.Env{Real: real, DryRun: dry, ReadOnly: readOnly, Testnet: testnet}
}

// preAuthorized reports whether a valid pre-authorization rule covers spec on
// its real account (allow_real_account on, kill switch off, rule active, hash
// equal). The per-intent limits are enforced again for every intent by the
// remote command service, so this only decides whether the intents may leave
// the runner at all.
func (s *ScriptSignal) preAuthorized(spec scriptsignal.Spec) (bool, string) {
	g := control.ScriptPreAuthOf(s.deps.Trading)
	if g == nil || g.Paused() != "" {
		return false, ""
	}
	ids, summary := g.ScriptPreAuthSummary(s.accountOf(spec.Act), spec.ID, spec.Hash)
	return len(ids) > 0, summary
}

// restore re-enables every persisted activation whose script is still live.
func (s *ScriptSignal) restore() {
	for id, act := range s.ownAll() {
		p := s.reg.Get(id)
		if p == nil {
			var err error
			if p, err = s.reg.Load(id); err != nil || p == nil {
				log.Warn("script signal: cannot restore script", zap.String("script", id), zap.Error(err))
				continue
			}
		}
		if p.Meta.Slot != script.SlotSignal {
			continue
		}
		if err := s.runner.Apply(scriptsignal.SpecFromProgram(p, act)); err != nil {
			log.Warn("script signal: restore apply fail", zap.String("script", id), zap.Error(err))
		}
	}
}

// onSwap follows registry swaps (activate, rollback, auto rollback, disable).
// It runs under the registry mutex, so it never waits for a running script.
func (s *ScriptSignal) onSwap(name string, _, now *script.Program) {
	act, ok := s.own(name)
	if now == nil || now.Meta.Slot != script.SlotSignal {
		// disabled: stop it here whoever owns the entry now, and forget our own activation so that nothing
		// resumes it with the old run configuration
		if ok {
			s.bump(name)
			if err := s.acts.Remove(name); err != nil {
				log.Warn("script signal: remove activation fail", zap.String("script", name), zap.Error(err))
			}
		}
		s.spawn(func() { s.runner.Remove(name) })
		return
	}
	if !ok {
		return
	}
	s.bump(name)
	if err := s.runner.Apply(scriptsignal.SpecFromProgram(now, act)); err != nil {
		log.Warn("script signal: apply after swap fail", zap.String("script", name), zap.Error(err))
	}
}

// syncAll re-reads the registry for every activation (after a rollback).
func (s *ScriptSignal) syncAll() {
	for id, act := range s.ownAll() {
		if p := s.reg.Get(id); p != nil && p.Meta.Slot == script.SlotSignal {
			_ = s.runner.Apply(scriptsignal.SpecFromProgram(p, act))
		} else {
			s.runner.Remove(id)
		}
	}
}

func (s *ScriptSignal) bump(id string) {
	s.mu.Lock()
	s.gen[id]++
	s.mu.Unlock()
}

// --- control.RemoteScriptController -------------------------------------------

func (s *ScriptSignal) Generation(id string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen[id]
}

func (s *ScriptSignal) infoOf(st scriptsignal.Status, act scriptsignal.Activation) control.RemoteScriptInfo {
	return control.RemoteScriptInfo{
		ID: st.ID, Hash: st.Hash, Version: st.Version, Account: s.accountOf(act), Pairs: st.Pairs, TimeFrames: st.TimeFrames,
		Cron: st.Cron, TickMS: act.TickMS, OrderEvents: slices.Clone(act.OrderEvents), Capabilities: slices.Clone(act.Capabilities), Carrier: act.Carrier, MaxCost: act.MaxCost, Confirmed: act.Confirmed, CanTrade: st.CanTrade,
		TradeNote: st.TradeNote, Runs: st.Runs, Failures: st.Failures, Notices: st.Notices, Intents: st.Intents,
		Blocked: st.Blocked, LastRunMS: st.LastRunMS, LastOK: st.LastOK, LastErr: st.LastErr,
	}
}

func (s *ScriptSignal) List() []control.RemoteScriptInfo {
	all := s.ownAll()
	var out []control.RemoteScriptInfo
	for _, st := range s.runner.Status() {
		out = append(out, s.infoOf(st, all[st.ID]))
	}
	return out
}

func (s *ScriptSignal) Info(id string) (control.RemoteScriptInfo, bool) {
	for _, it := range s.List() {
		if it.ID == id {
			return it, true
		}
	}
	return control.RemoteScriptInfo{}, false
}

// resolveVersion maps the hash a reviewer saw to a stored version. It accepts
// the store's source hash and the compiled program hash (full or an 8+ char
// prefix); empty means the latest version.
func (s *ScriptSignal) resolveVersion(id, hash string) (int, error) {
	if hash == "" {
		return 0, nil
	}
	if s.store == nil {
		return 0, errors.New("no script store bound; cannot resolve a version hash")
	}
	hist, err := s.store.History(id)
	if err != nil {
		return 0, err
	}
	match := func(h string) bool { return h == hash || (len(hash) >= 8 && strings.HasPrefix(h, hash)) }
	for i := len(hist) - 1; i >= 0; i-- {
		if match(hist[i].Hash) {
			return hist[i].N, nil
		}
	}
	for i := len(hist) - 1; i >= 0 && i >= len(hist)-20; i-- {
		src, _, gerr := s.store.Get(id, hist[i].N)
		if gerr != nil {
			continue
		}
		if p, cerr := script.Compile(id, src, ""); cerr == nil && match(p.Hash) {
			return hist[i].N, nil
		}
	}
	return 0, fmt.Errorf("version hash %s not found for script %s", hash, id)
}

func (s *ScriptSignal) Activate(req control.RemoteScript, account, actor string, confirmed bool) (control.RemoteScriptInfo, error) {
	if account == "" {
		account = s.account
	}
	if account != s.account {
		return control.RemoteScriptInfo{}, fmt.Errorf("account %q is not served by this runtime (%q)", account, s.account)
	}
	ver, err := s.resolveVersion(req.ID, req.Hash)
	if err != nil {
		return control.RemoteScriptInfo{}, err
	}
	// Validate with the signal slot before the registry swaps anything.
	var prog *script.Program
	if s.store != nil {
		src, _, gerr := s.store.Get(req.ID, ver)
		if gerr != nil {
			return control.RemoteScriptInfo{}, gerr
		}
		if prog, err = script.Compile(req.ID, src, script.SlotSignal); err != nil {
			return control.RemoteScriptInfo{}, err
		}
	}
	caps, err := grantable(prog, req.Capabilities)
	if err != nil {
		return control.RemoteScriptInfo{}, err
	}
	act := scriptsignal.Activation{
		Account: account, Pairs: req.Pairs, TimeFrames: req.TimeFrames, Cron: req.Cron, Capabilities: caps,
		Carrier: req.Carrier, MaxCost: req.MaxCost, Confirmed: confirmed, Actor: actor,
		TickMS: req.TickMS, OrderEvents: req.OrderEvents,
		Source: "remote", UpdatedMS: time.Now().UnixMilli(),
	}
	if prog != nil {
		if err = scriptsignal.Validate(scriptsignal.SpecFromProgram(prog, act)); err != nil {
			return control.RemoteScriptInfo{}, err
		}
	}
	prev, hadPrev := s.acts.Get(req.ID)
	if err = s.acts.Put(req.ID, act); err != nil {
		return control.RemoteScriptInfo{}, err
	}
	live, aerr := s.reg.Activate(req.ID, ver)
	if aerr != nil {
		s.restoreAct(req.ID, prev, hadPrev)
		return control.RemoteScriptInfo{}, aerr
	}
	if live.Meta.Slot != script.SlotSignal {
		s.restoreAct(req.ID, prev, hadPrev)
		return control.RemoteScriptInfo{}, fmt.Errorf("script %s is a %s script, not signal", req.ID, live.Meta.Slot)
	}
	if err = s.runner.Apply(scriptsignal.SpecFromProgram(live, act)); err != nil {
		s.restoreAct(req.ID, prev, hadPrev)
		s.syncAll()
		return control.RemoteScriptInfo{}, err
	}
	s.bump(req.ID)
	info, _ := s.Info(req.ID)
	return info, nil
}

func (s *ScriptSignal) restoreAct(id string, prev scriptsignal.Activation, had bool) {
	if had {
		_ = s.acts.Put(id, prev)
	} else {
		_ = s.acts.Remove(id)
	}
}

// grantable returns the capabilities to grant: the request (default: the
// meta declaration) limited to what the signal slot allows and meta declares.
func grantable(p *script.Program, want []script.Capability) ([]script.Capability, error) {
	spec, _ := script.Spec(script.SlotSignal)
	var declared []script.Capability
	if p != nil {
		declared = p.Meta.Capabilities
	}
	if len(want) == 0 {
		want = declared
	}
	var out []script.Capability
	for _, c := range want {
		if !slices.Contains(spec.Allowed, c) {
			return nil, fmt.Errorf("capability %s is not allowed in the signal slot", c)
		}
		if p != nil && !slices.Contains(declared, c) {
			return nil, fmt.Errorf("capability %s is not declared in meta.capabilities", c)
		}
		if !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	return out, nil
}

func (s *ScriptSignal) Disable(id string) error {
	s.runner.Remove(id)
	if err := s.acts.Remove(id); err != nil {
		return err
	}
	if p := s.reg.Get(id); p != nil {
		if err := s.reg.Disable(id); err != nil {
			return err
		}
	}
	s.runner.Purge(id)
	s.bump(id)
	return nil
}

func (s *ScriptSignal) Rollback(id string) (control.RemoteScriptInfo, error) {
	if _, ok := s.own(id); !ok {
		return control.RemoteScriptInfo{}, fmt.Errorf("script is not enabled: %s", id)
	}
	if _, err := s.reg.Rollback(id); err != nil {
		return control.RemoteScriptInfo{}, err
	}
	s.bump(id)
	info, _ := s.Info(id)
	return info, nil
}

// --- rpc.ScriptCommandProvider ----------------------------------------------

func (s *ScriptSignal) ListScripts(account string) []rpc.ScriptStatusItem {
	var out []rpc.ScriptStatusItem
	for _, it := range s.List() {
		if account != "" && it.Account != account {
			continue
		}
		out = append(out, rpc.ScriptStatusItem{
			ID: it.ID, Hash: it.Hash, Version: it.Version, Pairs: it.Pairs, TimeFrames: it.TimeFrames, Cron: it.Cron,
			HasTrade: slices.Contains(it.Capabilities, script.CapTrade), CanTrade: it.CanTrade, TradeNote: it.TradeNote,
			Runs: it.Runs, Failures: it.Failures, Notices: it.Notices, Intents: it.Intents, Blocked: it.Blocked,
			LastRunMS: it.LastRunMS, LastOK: it.LastOK, LastErr: it.LastErr,
		})
	}
	return out
}

// DisableScript goes through the remote command service so Telegram disables
// are rate limited, idempotent and audited like every other remote action.
func (s *ScriptSignal) DisableScript(account, id, actor string) error {
	if _, ok := s.Info(id); !ok {
		return fmt.Errorf("script is not enabled: %s", id)
	}
	_, err := s.svc.Run(control.RemoteCommand{
		Source: control.RemoteSourceTelegram, Actor: actor, Principal: actor, Account: s.accountForCommand(account),
		Action: control.RemoteActionScriptDisable, Script: &control.RemoteScript{ID: id},
	})
	return errToError(err)
}

func (s *ScriptSignal) accountForCommand(account string) string {
	if account != "" {
		return account
	}
	return s.account
}

func errToError(err *errs.Error) error {
	if err != nil {
		return err
	}
	return nil
}

// --- effect sinks -----------------------------------------------------------

func (s *ScriptSignal) notify(m scriptsignal.Message) {
	if s.send == nil {
		return
	}
	hash := m.Hash
	if len(hash) > 8 {
		hash = hash[:8]
	}
	var extra strings.Builder
	if len(m.Fields) > 0 {
		keys := slices.Sorted(maps.Keys(m.Fields))
		for _, k := range keys {
			fmt.Fprintf(&extra, "\n%s=%v", k, m.Fields[k])
		}
	}
	if m.Suppressed > 0 {
		fmt.Fprintf(&extra, "\n(+%d suppressed)", m.Suppressed)
	}
	account := m.Account
	if account == "" {
		account = s.account
	}
	s.send(map[string]interface{}{
		"type": rpc.MsgTypeScriptNotify, "account": account, "script": m.Script, "version": m.Version, "hash": hash,
		"symbol": m.Symbol, "timeframe": m.TimeFrame, "level": m.Level, "text": m.Text, "extra": extra.String(),
	})
}

type scriptIntentSink struct{ s *ScriptSignal }

// SubmitIntent turns an authorized intent into a remote command; the command
// service applies idempotency, audit and the final account checks.
func (k scriptIntentSink) SubmitIntent(_ context.Context, c scriptsignal.IntentCall) (scriptsignal.IntentResult, error) {
	var none scriptsignal.IntentResult
	var action string
	switch c.Intent.Action {
	case script.ActionEnter:
		action = control.RemoteActionScriptEnter
	case script.ActionExit:
		action = control.RemoteActionScriptExit
	case script.ActionSetStop:
		action = control.RemoteActionScriptSetStop
	default:
		return none, fmt.Errorf("unsupported intent %q", c.Intent.Action)
	}
	sc, serr := remoteScriptOf(c)
	if serr != nil {
		return none, serr
	}
	res, err := k.s.svc.Run(control.RemoteCommand{
		Source: control.RemoteSourceScript, Actor: "script:" + c.Script, Principal: "script:" + c.Script,
		Account: k.s.accountForCommand(c.Act.Account), Action: action, Idempotency: c.CommandID(),
		Confirmed: c.Act.Confirmed, Script: sc,
	})
	out := scriptsignal.IntentResult{}
	if res != nil {
		out.Submitted, out.OrderIDs = res.Submitted || res.CloseNum > 0, res.OrderIDs
		for _, id := range res.OrderIDs {
			out.SharedLots = append(out.SharedLots, k.s.svc.SharedLot(k.s.accountForCommand(c.Act.Account), id))
		}
	}
	if err != nil {
		// The text goes into the rule's events and notices: code and message only, never the stack with server paths.
		return out, intentError{err}
	}
	return out, nil
}

// intentError is the sink's refusal as the journal words it, keeping the class of the command error.
type intentError struct{ err *errs.Error }

func (e intentError) Error() string { return e.err.Short() }
func (e intentError) Unwrap() error {
	if err := e.err; err != nil {
		return err
	}
	return nil
}

// remoteScriptOf is the command payload of an intent.
func remoteScriptOf(c scriptsignal.IntentCall) (*control.RemoteScript, error) {
	sc := &control.RemoteScript{
		ID: c.Script, Hash: c.Hash, Carrier: c.Act.Carrier, MaxCost: c.Act.MaxCost, Event: c.Event, Seq: c.Seq,
		Symbol: c.Symbol, Side: c.Intent.Side, Cost: c.Act.MaxCost, CommandID: c.CommandID(),
		OrderID: c.Intent.OrderID, StopPrice: c.Intent.Price, Rule: c.Managed, MaxLeverage: c.Act.Limits.MaxLeverage,
	}
	if c.Intent.Action != script.ActionEnter || c.Managed {
		sc.Tag = c.Intent.Tag
	}
	if err := applyIntentArgs(sc, c.Intent); err != nil {
		return nil, err
	}
	return sc, nil
}

// Protects implements signal.Protector.
func (k scriptIntentSink) Protects(c scriptsignal.IntentCall) bool {
	sc, err := remoteScriptOf(c)
	return err == nil && k.s.svc.ScriptProtects(k.s.accountForCommand(c.Act.Account), *sc)
}

// EntryOrder implements signal.EntryResolver.
func (k scriptIntentSink) EntryOrder(c scriptsignal.IntentCall) (int64, string, bool) {
	return k.s.svc.ScriptEntryOrder(k.s.accountForCommand(c.Act.Account), c.Script, c.CommandID())
}

// applyIntentArgs copies the arguments of an intent into the command. An argument that the live path cannot honour
// fails the intent, so an order is never placed without something the script asked for.
func applyIntentArgs(sc *control.RemoteScript, in script.Intent) error {
	var fields map[string]*float64
	cost := 0.0
	if in.Action == "enter" {
		fields = map[string]*float64{"cost": &cost, "limit": &sc.Limit, "stopLoss": &sc.StopLoss,
			"stopLossPct": &sc.StopLossPct, "takeProfit": &sc.TakeProfit, "takeProfitPct": &sc.TakeProfitPct, "leverage": &sc.Leverage}
	}
	for _, key := range slices.Sorted(maps.Keys(in.Args)) {
		if in.Args[key] == nil {
			continue
		}
		dst := fields[key]
		if dst == nil {
			return fmt.Errorf("unsupported ctx.%s argument %q in signal scripts", in.Action, key)
		}
		var v float64
		switch n := in.Args[key].(type) {
		case float64:
			v = n
		case int:
			v = float64(n)
		case int64:
			v = float64(n)
		}
		if !(v > 0) || math.IsInf(v, 0) {
			return fmt.Errorf("ctx.%s argument %q must be a positive number", in.Action, key)
		}
		*dst = v
	}
	if cost > 0 {
		sc.Cost = min(cost, sc.Cost) // the activation max_cost caps every entry
	}
	return nil
}

// registryFailures maps failures to the live version only; a late report from
// a call that started before a swap must not count against the new version.
type registryFailures struct{ r *script.Registry }

func (f registryFailures) ReportFailure(id, hash string, _ error) bool {
	p := f.r.Get(id)
	if p == nil || p.Hash != hash {
		return false
	}
	return f.r.ReportFailureFor(id, p)
}

func (f registryFailures) ReportSuccess(id, hash string) {
	if p := f.r.Get(id); p != nil && p.Hash == hash {
		f.r.ReportSuccess(id)
	}
}

var _ control.RemoteScriptController = (*ScriptSignal)(nil)
var _ rpc.ScriptCommandProvider = (*ScriptSignal)(nil)
