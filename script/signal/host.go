package signal

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"go.uber.org/zap"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
)

// A RuleHost runs the rules a managing site has synced for one account. It has its own Runner and keeps everything
// under its directory: the desired set, the kill switch and auto-disabled versions (host.json), ctx.state, ctx.kv,
// limit ledgers and the event journal. Removing a rule never deletes its state.

const (
	maxRuleSymbols = 20
	maxRuleTTLMS   = 30 * 86400_000
	maxFailures    = 5
	hostFile       = "host.json"
)

type hostState struct {
	Account  string            `json:"account"`
	Desired  DesiredSet        `json:"desired"`
	Killed   bool              `json:"killed,omitempty"`
	KilledBy string            `json:"killed_by,omitempty"`
	Disabled map[string]string `json:"disabled,omitempty"` // rule id -> auto-disabled hash
	// Suspended keeps the rules an outage holds, rule id -> hash, so that a restart does not tell of it again.
	Suspended map[string]string `json:"suspended,omitempty"`
	// Fallback keeps, for a rule whose new version was rejected, the version that goes on closing and protecting.
	Fallback map[string]RuleSpec `json:"fallback,omitempty"`
}

// RuleHost is safe for concurrent use.
type RuleHost struct {
	account string
	dir     string
	runner  *Runner
	journal *FileJournal
	clock   func() int64

	sync   sync.Mutex // serializes Sync; Kill does not take it: a sync may be waiting for a slow rule
	saveMu sync.Mutex // serializes writes of host.json

	mu       sync.Mutex
	st       hostState
	errs     map[string]string // rule id -> why it is not running
	failures map[string]int

	unavailable func() bool      // Options.Unavailable
	lastOutage  map[string]int64 // suspended rule id -> time of its last failure

	// the heartbeat of the run before this one and whether its restart still has to be reported
	prev      aliveState
	openedMS  int64
	restarted bool // set only while the persisted rules are applied at open
	reportDue atomic.Bool
	reporting atomic.Bool
	lastBeat  atomic.Int64
	stopped   sync.Once
}

// OpenRuleHost restores the host of account in dir. base supplies the environment of the runner (readers, sink,
// env, notify, ...); its stores, journal, pause hook and limits are replaced by those of the host.
func OpenRuleHost(account, dir string, base Options) (*RuleHost, error) {
	if base.Clock == nil {
		return nil, errors.New("scriptsignal: a rule host needs a clock")
	}
	journal, err := OpenFileJournal(dir, base.Clock)
	if err != nil {
		return nil, err
	}
	h := &RuleHost{account: account, dir: dir, journal: journal, clock: base.Clock, failures: map[string]int{},
		errs: map[string]string{}, st: hostState{Account: account},
		unavailable: base.Unavailable, lastOutage: map[string]int64{}}
	raw, err := os.ReadFile(filepath.Join(dir, hostFile))
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		if err = json.Unmarshal(raw, &h.st); err != nil {
			return nil, fmt.Errorf("rule host %s: %w", account, err)
		}
	}
	opt := base
	opt.State = NewFileStateStore(filepath.Join(dir, "state"))
	opt.KV = NewFileKVStore(filepath.Join(dir, "kv"))
	opt.Ledger = NewFileLedger(filepath.Join(dir, "ledger"))
	opt.Journal = journal
	opt.Failures = h
	opt.Managed = true
	opt.MaxConcurrent = 1 // one rule at a time: what the memory watchdog stops is the rule that caused it
	opt.CatchUp, opt.OnTick = h.catchUp, h.beat
	h.prev, h.openedMS = h.readAlive(), base.Clock()
	h.restarted = h.prev.MS > 0
	for id := range h.st.Suspended {
		h.lastOutage[id] = h.openedMS
	}
	h.reportDue.Store(h.restarted)
	limits := accountLimits(h.st.Desired.AccountLimits)
	opt.AccountLimits = &limits
	opt.Paused = func() string {
		h.mu.Lock()
		killed := h.st.Killed
		h.mu.Unlock()
		if killed {
			return "rule kill switch"
		}
		if base.Paused != nil {
			return base.Paused()
		}
		return ""
	}
	if h.runner, err = New(opt); err != nil {
		return nil, err
	}
	h.sync.Lock()
	defer h.sync.Unlock()
	h.apply(h.st.Desired, nil)
	h.restarted = false
	return h, nil
}

func accountLimits(l *AccountLimits) AccountLimits {
	if l == nil {
		return AccountLimits{}
	}
	return *l
}

func (h *RuleHost) save() error {
	h.saveMu.Lock()
	defer h.saveMu.Unlock()
	h.mu.Lock()
	raw, err := json.Marshal(h.st)
	h.mu.Unlock()
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(h.dir, hostFile), raw)
}

// Sync makes set the desired rules of the account. Rules that cannot run are reported in the returned state; the
// others run.
func (h *RuleHost) Sync(set DesiredSet) (RulesState, error) {
	h.sync.Lock()
	defer h.sync.Unlock()
	h.mu.Lock()
	if set.Resume {
		h.st.Killed, h.st.KilledBy = false, ""
	}
	set.Resume = false
	previous := h.st.Desired.Rules
	h.st.Desired = set
	h.mu.Unlock()
	if err := h.save(); err != nil {
		return RulesState{}, err
	}
	h.runner.setAccountLimits(accountLimits(set.AccountLimits))
	h.apply(set, previous)
	if err := h.save(); err != nil {
		return RulesState{}, err
	}
	return h.State(), nil
}

// start runs one rule; exitsOnly keeps it from opening.
func (h *RuleHost) start(rule RuleSpec, exitsOnly bool) error {
	spec, err := CompileRule(h.account, rule)
	if err == nil {
		err = h.checkRule(spec)
	}
	if err != nil {
		return err
	}
	spec.ExitsOnly = exitsOnly
	return h.runner.Apply(spec)
}

// protects reports whether a running spec could act on the account's positions.
func protects(spec *Spec) bool { return spec.Act.HasCap(script.CapTrade) && !spec.Act.DryRun }

// lost records, and tells the owner at once, that a trading rule no longer does what it did.
func (h *RuleHost) lost(spec *Spec, reason, text string, exitsOnly bool, cause error) {
	level := "error"
	if reason == "removed" {
		level = "warn"
	}
	detail := map[string]any{"reason": reason, "exits_only": exitsOnly}
	if cause != nil {
		detail["code"], detail["error"] = causeCode(cause), cause.Error()
	}
	h.runner.record(spec, Event{Kind: EventProtectionLost, Level: level, Message: text, Detail: detail})
	h.runner.deliver(Message{Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version,
		Level: level, Text: text, TimeMS: h.clock()})
}

// keepProtecting goes on running the previous version of a rule whose new version cannot run, without entries.
func (h *RuleHost) keepProtecting(rule RuleSpec, previous []RuleSpec, cause error) bool {
	h.mu.Lock()
	old, have := h.st.Fallback[rule.ID]
	h.mu.Unlock()
	if !have {
		for _, p := range previous {
			if p.ID == rule.ID && p.Hash != rule.Hash {
				old, have = p, true
			}
		}
	}
	running, _ := h.runner.running(rule.ID)
	if !have || h.start(old, true) != nil {
		if running != nil && protects(running) {
			h.lost(running, "version_rejected", "the new version cannot run and nothing protects the rule's positions: "+cause.Error(), false, cause)
		}
		return false
	}
	spec, _ := h.runner.running(rule.ID)
	h.mu.Lock()
	if h.st.Fallback == nil {
		h.st.Fallback = map[string]RuleSpec{}
	}
	_, told := h.st.Fallback[rule.ID]
	h.st.Fallback[rule.ID] = old
	h.mu.Unlock()
	if spec != nil && protects(spec) && !told {
		h.lost(spec, "version_rejected", "the new version was rejected, the previous one only closes and protects now: "+cause.Error(), true, cause)
	}
	return true
}

func (h *RuleHost) apply(set DesiredSet, previous []RuleSpec) {
	errs, keep, seen := map[string]string{}, map[string]bool{}, map[string]bool{}
	for _, rule := range set.Rules {
		if seen[rule.ID] {
			errs[rule.ID] = "listed twice"
			continue
		}
		seen[rule.ID] = true
		h.mu.Lock()
		disabled := h.st.Disabled[rule.ID]
		if disabled != "" && disabled != rule.Hash {
			delete(h.st.Disabled, rule.ID) // a new version gets a new chance
			delete(h.failures, rule.ID)
			disabled = ""
		}
		if h.st.Suspended[rule.ID] != rule.Hash {
			delete(h.st.Suspended, rule.ID)
		}
		h.mu.Unlock()
		if disabled != "" {
			errs[rule.ID] = autoDisabledText
			continue
		}
		if err := h.start(rule, false); err != nil {
			errs[rule.ID] = err.Error()
			if h.keepProtecting(rule, previous, err) {
				errs[rule.ID] = "new version rejected, the previous one still closes and protects: " + err.Error()
				keep[rule.ID] = true
			}
			continue
		}
		h.mu.Lock()
		delete(h.st.Fallback, rule.ID)
		h.mu.Unlock()
		keep[rule.ID] = true
	}
	for _, st := range h.runner.Status() {
		if !keep[st.ID] {
			if spec, ok := h.runner.running(st.ID); ok && !seen[st.ID] && protects(spec) {
				h.lost(spec, "removed", "the rule was removed: it no longer closes or protects its positions", false, nil)
			}
			h.runner.Remove(st.ID)
		}
	}
	h.mu.Lock()
	maps.DeleteFunc(h.st.Fallback, func(id string, _ RuleSpec) bool { return !seen[id] })
	// a rule taken out of the set starts over when it comes back
	gone := func(id, _ string) bool { return !seen[id] }
	maps.DeleteFunc(h.st.Disabled, gone)
	maps.DeleteFunc(h.st.Suspended, gone)
	maps.DeleteFunc(h.failures, func(id string, _ int) bool { return !seen[id] })
	h.errs = errs
	h.mu.Unlock()
}

// SuspendedText is the RuleStatus.Error of a rule held by EventSuspended.
const SuspendedText = "suspended: the account's order service is unavailable; the rule resumes by itself"

const autoDisabledText = "auto-disabled after 5 consecutive failures; publish a new version"

// CompileRule turns a synced rule into a runner spec of account, refusing a source that does not match its id and
// hash.
func CompileRule(account string, rule RuleSpec) (Spec, error) {
	prog, err := script.Compile(rule.ID, rule.Source, script.SlotSignal)
	if err != nil {
		return Spec{}, err
	}
	switch {
	case prog.Meta.Slot != script.SlotSignal:
		return Spec{}, fmt.Errorf("a rule must be a signal script, got slot %q", prog.Meta.Slot)
	case prog.Meta.Name != rule.ID:
		return Spec{}, fmt.Errorf("meta.name %q differs from the rule id %q", prog.Meta.Name, rule.ID)
	case prog.Hash != rule.Hash:
		return Spec{}, fmt.Errorf("source hash %s differs from the declared %s", prog.Hash, rule.Hash)
	}
	act := rule.Activation
	if act.Account != "" && act.Account != account {
		return Spec{}, fmt.Errorf("activation of account %q sent to account %q", act.Account, account)
	}
	act.Account, act.Source = account, RuleSource
	if len(act.Capabilities) == 0 {
		act.Capabilities = slices.Clone(prog.Meta.Capabilities)
	}
	meta := prog.Meta
	meta.Version = rule.Version
	return Spec{ID: rule.ID, Hash: prog.Hash, Meta: meta, Prog: prog, Act: act}, nil
}

// RuleSource is Activation.Source of the rules of a RuleHost.
const RuleSource = "rules"

func (h *RuleHost) checkRule(spec Spec) error {
	act, now := spec.Act, h.clock()
	if len(act.Pairs) > maxRuleSymbols {
		return fmt.Errorf("a rule covers at most %d symbols", maxRuleSymbols)
	}
	if !act.HasCap(script.CapTrade) {
		return nil
	}
	switch {
	case act.ExpiresMS <= 0:
		return errors.New("a trading rule needs expires_ms")
	case act.ExpiresMS > now+maxRuleTTLMS:
		return errors.New("expires_ms is more than 30 days ahead")
	case !act.DryRun && !act.Confirmed:
		return errors.New("a trading rule that is not a dry run needs confirmed")
	}
	return nil
}

// State reports what the host does with every desired rule.
func (h *RuleHost) State() RulesState {
	now := h.clock()
	h.mu.Lock()
	defer h.mu.Unlock()
	res := RulesState{Rules: []RuleStatus{}, Killed: h.st.Killed}
	for _, rule := range h.st.Desired.Rules {
		st := RuleStatus{ID: rule.ID, Version: rule.Version, Hash: rule.Hash, SyncState: SyncRunning}
		switch {
		case h.st.Disabled[rule.ID] == rule.Hash && rule.Hash != "":
			st.SyncState, st.Error = SyncError, autoDisabledText
		case h.errs[rule.ID] != "":
			st.SyncState, st.Error = SyncError, h.errs[rule.ID]
		case h.st.Suspended[rule.ID] == rule.Hash && rule.Hash != "":
			st.SyncState, st.Error = SyncError, SuspendedText
		case rule.Activation.ExpiresMS > 0 && now >= rule.Activation.ExpiresMS:
			st.SyncState, st.Error = SyncError, "expired"
		}
		res.Rules = append(res.Rules, st)
	}
	sort.SliceStable(res.Rules, func(i, j int) bool { return res.Rules[i].ID < res.Rules[j].ID })
	return res
}

// Events returns the journal page after a cursor.
func (h *RuleHost) Events(after int64, limit int) (EventsPage, error) {
	events, err := h.journal.After(after, limit)
	if err != nil {
		return EventsPage{}, err
	}
	page := EventsPage{Events: events, Next: after, Latest: h.journal.Latest()}
	if len(events) > 0 {
		page.Next = events[len(events)-1].Seq
	}
	return page, nil
}

// Kill stops every trade action of the account's rules until a sync with resume. Rules keep evaluating and
// notifying; open positions are left as they are.
func (h *RuleHost) Kill(by string) (RulesState, error) {
	h.mu.Lock()
	h.st.Killed, h.st.KilledBy = true, by
	h.mu.Unlock()
	err := h.save()
	_, jerr := h.journal.Append(publicEvent(Event{TS: h.clock(), Kind: EventState, Account: h.account, Level: "warn",
		Message: "rule kill switch on", Detail: map[string]any{"state": "killed", "by": by}}))
	return h.State(), errors.Join(err, jerr)
}

// OnOrder offers an order change of the account to its rules.
func (h *RuleHost) OnOrder(ev OrderEvent) { h.runner.OnOrder(ev) }

// OnStopEditFailed offers the final failure of a stop or take-profit change of an order to its rules.
func (h *RuleHost) OnStopEditFailed(account string, failure core.StopEditFailure) {
	h.runner.OnStopEditFailed(account, failure)
}

// Status returns the runner's per-rule counters.
func (h *RuleHost) Status() []Status { return h.runner.Status() }

// Stop waits for running calls to unwind, after saying what is left unprotected.
func (h *RuleHost) Stop() {
	h.stopped.Do(func() {
		now := h.clock()
		// stopping again before the last restart was reported keeps that heartbeat: the gap is still to be told
		if !h.reportDue.Load() {
			h.announceStop(now)
			h.writeAlive(now, true)
		}
		h.runner.Stop()
	})
}

// ReportSuccess and ReportFailure count consecutive failures (FailureReporter).
func (h *RuleHost) ReportSuccess(id, _ string) {
	h.mu.Lock()
	delete(h.failures, id)
	h.mu.Unlock()
}

func (h *RuleHost) ReportFailure(id, hash string, cause error) bool {
	h.mu.Lock()
	h.failures[id]++
	disable := h.failures[id] == maxFailures
	if disable {
		if h.st.Disabled == nil {
			h.st.Disabled = map[string]string{}
		}
		h.st.Disabled[id] = hash
	}
	var spec RuleSpec
	for _, r := range h.st.Desired.Rules {
		if r.ID == id {
			spec = r
		}
	}
	h.mu.Unlock()
	if !disable {
		return false
	}
	if err := h.save(); err != nil {
		log.Error("script rules: save auto-disable fail", zap.String("rule", id), zap.Error(err))
	}
	if _, err := h.journal.Append(publicEvent(Event{TS: h.clock(), Rule: id, Version: spec.Version, Hash: hash, Account: h.account,
		Kind: EventAutoDisabled, Level: "error", Message: autoDisabledText + ": " + cause.Error(),
		Detail: failureDetail(causeCode(cause), cause)})); err != nil {
		log.Error("script rules: append event fail", zap.String("rule", id), zap.Error(err))
	}
	if running, ok := h.runner.running(id); ok && protects(running) {
		h.lost(running, "auto_disabled", "the rule was auto-disabled and no longer closes or protects its positions: "+cause.Error(), false, cause)
	}
	// Remove waits for the worker this is called from
	h.runner.spawn(func() { h.runner.Remove(id) })
	return false
}

// Tick runs the triggers due now. The host's own driver does this; hosts built with a negative TickInterval are
// driven by their owner.
func (h *RuleHost) Tick() { h.runner.tick(h.clock()) }
