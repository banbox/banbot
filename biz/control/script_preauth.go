package control

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/script"
	"github.com/google/uuid"

	_ "modernc.org/sqlite"
)

const (
	ScriptPreAuthActive  = "active"
	ScriptPreAuthRevoked = "revoked"
	ScriptPreAuthExpired = "expired"

	// ScriptPreAuthMaxValid is the longest validity of one rule.
	ScriptPreAuthMaxValid = 7 * 24 * time.Hour

	scriptPreAuthFile = "script-preauth.sqlite"
)

// Denial codes of ScriptIntentDenied.
const (
	DenyRealAccountOff = "real_account_disabled"
	DenyKillSwitch     = "kill_switch"
	DenyNoGuard        = "no_preauth_store"
	DenyNoRule         = "no_rule"
	DenyHashMismatch   = "hash_mismatch"
	DenyRuleExpired    = "rule_expired"
	DenyRuleNotStarted = "rule_not_started"
	DenySymbol         = "symbol_not_allowed"
	DenyCarrier        = "carrier_not_allowed"
	DenyAction         = "action_not_allowed"
	DenyReduceOnly     = "reduce_only"
	DenyNotionalUnk    = "notional_unknown"
	DenyMaxCost        = "max_cost_exceeded"
	DenyDailyNotional  = "daily_notional_exceeded"
	DenyDailyCount     = "daily_count_exceeded"
)

// ScriptPreAuth is one pre-authorization rule.
type ScriptPreAuth struct {
	ID               string   `json:"id"`
	Script           string   `json:"script"`
	Hash             string   `json:"hash"`
	Account          string   `json:"account"`
	Carrier          string   `json:"carrier,omitempty"` // empty: any carrier
	Symbols          []string `json:"symbols"`
	MaxCost          float64  `json:"max_cost"`           // per order notional (quote currency)
	DailyMaxNotional float64  `json:"daily_max_notional"` // per UTC day
	DailyMaxCount    int      `json:"daily_max_count"`    // entries per UTC day
	ReduceOnly       bool     `json:"reduce_only"`
	ValidFromMS      int64    `json:"valid_from_ms"`
	ValidUntilMS     int64    `json:"valid_until_ms"`
	CreatedBy        string   `json:"created_by"`            // the human who created or approved the rule
	ProposedBy       string   `json:"proposed_by,omitempty"` // the Agent principal that proposed it, if any
	CreatedAtMS      int64    `json:"created_at_ms"`
	Status           string   `json:"status"`
	RevokedBy        string   `json:"revoked_by,omitempty"`
	RevokedAtMS      int64    `json:"revoked_at_ms,omitempty"`

	// filled by List/Get
	UsedNotionalToday float64 `json:"used_notional_today"`
	UsedCountToday    int     `json:"used_count_today"`
}

// Summary is the one-line description shown in confirmations and notices.
func (r ScriptPreAuth) Summary() string {
	mode := ""
	if r.ReduceOnly {
		mode = " reduce_only"
	}
	return fmt.Sprintf("%s %s@%s hash=%s symbols=%s max_cost=%g daily_notional=%g daily_count=%d until=%s%s",
		r.ID, r.Script, r.Account, shortScriptHash(r.Hash), strings.Join(r.Symbols, ","), r.MaxCost, r.DailyMaxNotional,
		r.DailyMaxCount, time.UnixMilli(r.ValidUntilMS).UTC().Format(time.RFC3339), mode)
}

func shortScriptHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

// ScriptIntentDenied is the structured refusal of CheckScriptIntent. A denial
// is never a script failure: callers must not report it to the auto-rollback
// logic.
type ScriptIntentDenied struct {
	Code   string `json:"code"`
	Reason string `json:"reason"`
	RuleID string `json:"rule_id,omitempty"`
}

func (e *ScriptIntentDenied) Error() string {
	return "script intent denied (" + e.Code + "): " + e.Reason
}

// IsScriptIntentDenied reports whether err is (or wraps) a pre-authorization denial.
func IsScriptIntentDenied(err error) (*ScriptIntentDenied, bool) {
	var d *ScriptIntentDenied
	if errors.As(err, &d) {
		return d, true
	}
	return nil, false
}

// ScriptReservation is an accepted intent holding its quota. Release gives
// the quota back when the order could not be queued (nil-safe, idempotent).
type ScriptReservation struct {
	g        *ScriptPreAuthGuard
	RuleID   string
	day      string
	notional float64
	count    int
	done     atomic.Bool
}

// Release returns the reserved quota.
func (r *ScriptReservation) Release() {
	if r == nil || r.g == nil || r.count == 0 && r.notional == 0 || !r.done.CompareAndSwap(false, true) {
		return
	}
	_ = r.g.store.release(r.RuleID, r.day, r.notional, r.count)
}

// ScriptIntentRequest is the input of one check.
type ScriptIntentRequest struct {
	Intent   script.Intent
	Account  string
	Script   string
	Hash     string
	Carrier  string
	Symbol   string  // defaults to Intent.Symbol
	Notional float64 // estimated notional of an entry in quote currency; 0 = unknown
}

// ScriptPreAuthGuard owns the rule store and the process-wide gates.
type ScriptPreAuthGuard struct {
	kill  *core.KillSwitch
	store *scriptPreAuthStore
	// AllowRealAccount mirrors api_server.mcp.allow_real_account. nil means false.
	AllowRealAccount func() bool
	Now              func() time.Time

	// notifier delivers denial and kill-switch notices (see SetNotifier).
	notifier atomic.Pointer[notify.Notifier]

	latched atomic.Bool
	closed  atomic.Bool
	denyMu  sync.Mutex
	denyAt  map[string]int64
}

// ScriptPreAuthOf returns the script pre-authorization guard bound to a runtime (nil when none).
func ScriptPreAuthOf(s *biz.TradingState) *ScriptPreAuthGuard {
	return biz.SlotOf[ScriptPreAuthGuard](s).Load()
}

// BindScriptPreAuth binds (nil unbinds) the script pre-authorization guard of a runtime.
func BindScriptPreAuth(s *biz.TradingState, g *ScriptPreAuthGuard) {
	if s != nil {
		biz.SlotOf[ScriptPreAuthGuard](s).Store(g)
	}
}

// OpenScriptPreAuthGuard opens (creating when needed) the rule store under dataDir and subscribes the guard
// to the kill switch (latching script trade until a human resumes it); a switch that is already tripped
// latches immediately. The guard is bound to a runtime with BindScriptPreAuth. KillSwitch.Subscribe
// has no unsubscribe, so Close makes the subscription inert.
func OpenScriptPreAuthGuard(k *core.KillSwitch, dataDir string) (*ScriptPreAuthGuard, error) {
	st, err := openScriptPreAuthStore(dataDir)
	if err != nil {
		return nil, err
	}
	g := &ScriptPreAuthGuard{kill: k, store: st, Now: time.Now, denyAt: map[string]int64{}}
	if k.Tripped() {
		g.latched.Store(true)
	}
	k.Subscribe(g.onKillSwitch)
	return g, nil
}

// SetNotifier sets where denial and kill-switch notices go (nil drops them). The guard is shared by the
// runtimes of a process, so the entry points it at the notifier of the runtime that bound it last.
func (g *ScriptPreAuthGuard) SetNotifier(n notify.Notifier) {
	if n == nil {
		g.notifier.Store(nil)
		return
	}
	g.notifier.Store(&n)
}

// Close closes the store.
func (g *ScriptPreAuthGuard) Close() error {
	g.closed.Store(true)
	return g.store.db.Close()
}

func (g *ScriptPreAuthGuard) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}

func (g *ScriptPreAuthGuard) notify(level, account, name, hash, text string) {
	var n notify.Notifier
	if p := g.notifier.Load(); p != nil {
		n = *p
	}
	notify.Send(context.Background(), n, notify.Message{Type: notify.MsgTypeScriptNotify, Account: account, Fields: map[string]any{
		"script": name, "version": "?", "hash": shortScriptHash(hash),
		"symbol": "", "timeframe": "", "level": level, "text": text, "extra": "",
	}})
}

func (g *ScriptPreAuthGuard) onKillSwitch(st core.KillSwitchState) {
	if g.closed.Load() {
		return
	}
	if st.On {
		g.latched.Store(true)
		g.notify("error", "", "", "", "kill switch tripped: every script trade intent is paused ("+st.Reason+")")
		return
	}
	g.notify("warn", "", "", "", "kill switch cleared, but script trading stays paused until a human resumes it (POST /api/bot/script_preauth/resume)")
}

// Latched reports whether script trading is paused by a kill switch trip that
// has not been resumed by a human.
func (g *ScriptPreAuthGuard) Latched() bool { return g != nil && g.latched.Load() }

// Resume re-enables script trading after a kill-switch trip. Only the
// human-authenticated REST path may call it; it refuses while the switch is on.
func (g *ScriptPreAuthGuard) Resume(by string) error {
	if g.kill.Tripped() {
		return errors.New("kill switch is still tripped; reset it first")
	}
	g.latched.Store(false)
	g.notify("warn", "", "", "", "script trading resumed by "+by)
	return nil
}

func (g *ScriptPreAuthGuard) deny(req ScriptIntentRequest, code, reason, ruleID string) error {
	d := &ScriptIntentDenied{Code: code, Reason: reason, RuleID: ruleID}
	now := g.now().UnixMilli()
	key := req.Account + "|" + req.Script + "|" + code
	g.denyMu.Lock()
	last := g.denyAt[key]
	send := now-last >= int64(time.Minute/time.Millisecond)
	if send {
		g.denyAt[key] = now
	}
	g.denyMu.Unlock()
	if send {
		g.notify("warn", req.Account, req.Script, req.Hash, "trade intent denied: "+d.Error())
	}
	return d
}

// Gate runs the process-wide checks that need no rule (real-account switch,
// kill switch) and returns nil when they pass.
func (g *ScriptPreAuthGuard) gate() (code, reason string) {
	if g.AllowRealAccount == nil || !g.AllowRealAccount() {
		return DenyRealAccountOff, "api_server.mcp.allow_real_account is false"
	}
	if g.kill.Tripped() {
		return DenyKillSwitch, "kill switch is tripped"
	}
	if g.latched.Load() {
		return DenyKillSwitch, "script trading is paused after a kill switch trip; a human must resume it"
	}
	return "", ""
}

// KillSwitchPaused reports why every script trade intent is held back by the
// kill switch (tripped, or tripped earlier and not yet resumed by a human).
func (g *ScriptPreAuthGuard) KillSwitchPaused() string {
	if g == nil {
		return ""
	}
	if g.kill.Tripped() {
		return "kill switch is tripped"
	}
	if g.latched.Load() {
		return "paused after a kill switch trip; a human must resume script trading"
	}
	return ""
}

// Paused reports why script trade is globally stopped ("" when running).
func (g *ScriptPreAuthGuard) Paused() string {
	if g == nil {
		return "pre-authorization store is not installed"
	}
	_, reason := g.gate()
	return reason
}

// Check validates one intent on a REAL account against the rules and, for an
// entry, reserves its notional and count atomically. The caller must call
// Release on the returned reservation when the order is not queued.
func (g *ScriptPreAuthGuard) Check(req ScriptIntentRequest) (*ScriptReservation, error) {
	if req.Symbol == "" {
		req.Symbol = req.Intent.Symbol
	}
	if code, reason := g.gate(); code != "" {
		return nil, g.deny(req, code, reason, "")
	}
	action := req.Intent.Action
	if action != "enter" && action != "exit" {
		return nil, g.deny(req, DenyAction, "unsupported action "+action, "")
	}
	rules, err := g.store.rulesFor(req.Account, req.Script)
	if err != nil {
		return nil, g.deny(req, DenyNoGuard, "rule store unavailable: "+err.Error(), "")
	}
	nowMS := g.now().UnixMilli()
	day := g.now().UTC().Format("2006-01-02")
	var first *ScriptIntentDenied
	fail := func(code, reason, id string) {
		if first == nil {
			first = &ScriptIntentDenied{Code: code, Reason: reason, RuleID: id}
		}
	}
	anyActive, hashSeen := false, false
	for _, r := range rules {
		if r.Status != ScriptPreAuthActive {
			continue
		}
		anyActive = true
		if r.Hash != req.Hash {
			continue
		}
		hashSeen = true
		switch {
		case nowMS >= r.ValidUntilMS:
			fail(DenyRuleExpired, "rule "+r.ID+" expired", r.ID)
			continue
		case nowMS < r.ValidFromMS:
			fail(DenyRuleNotStarted, "rule "+r.ID+" is not valid yet", r.ID)
			continue
		case r.Carrier != "" && req.Carrier != r.Carrier:
			fail(DenyCarrier, fmt.Sprintf("carrier %q is not allowed by rule %s", req.Carrier, r.ID), r.ID)
			continue
		case !slices.Contains(r.Symbols, req.Symbol):
			fail(DenySymbol, fmt.Sprintf("symbol %q is not allowed by rule %s", req.Symbol, r.ID), r.ID)
			continue
		}
		if action == "exit" {
			// Exits only reduce risk: no quota, but the rule must be valid.
			return &ScriptReservation{g: g, RuleID: r.ID}, nil
		}
		if r.ReduceOnly {
			fail(DenyReduceOnly, "rule "+r.ID+" is reduce_only: entries are not allowed", r.ID)
			continue
		}
		n := req.Notional
		if n <= 0 || math.IsNaN(n) || math.IsInf(n, 0) {
			fail(DenyNotionalUnk, "entry notional is unknown; set legalCost or amount so it can be bounded", r.ID)
			continue
		}
		if n > r.MaxCost {
			fail(DenyMaxCost, fmt.Sprintf("notional %g exceeds max_cost %g of rule %s", n, r.MaxCost, r.ID), r.ID)
			continue
		}
		code, reason, rerr := g.store.reserve(r, day, n)
		if rerr != nil {
			fail(DenyNoGuard, "reserve quota: "+rerr.Error(), r.ID)
			continue
		}
		if code != "" {
			fail(code, reason, r.ID)
			continue
		}
		return &ScriptReservation{g: g, RuleID: r.ID, day: day, notional: n, count: 1}, nil
	}
	switch {
	case first != nil:
		return nil, g.deny(req, first.Code, first.Reason, first.RuleID)
	case anyActive && !hashSeen:
		return nil, g.deny(req, DenyHashMismatch, "script changed since the rule was approved (hash mismatch); create a new rule for the new version", "")
	default:
		return nil, g.deny(req, DenyNoRule, "no active pre-authorization rule; create one in the dashboard", "")
	}
}

// CheckIntent is the entry point of every script trade intent. It assumes a real-money account; callers skip it
// for dry_run/paper. A nil guard denies (the store is not installed).
func (g *ScriptPreAuthGuard) CheckIntent(intent script.Intent, account, scriptName, hash string, notionalEstimate float64, carrier string) (*ScriptReservation, error) {
	if g == nil {
		return nil, &ScriptIntentDenied{Code: DenyNoGuard, Reason: "script pre-authorization store is not installed"}
	}
	return g.Check(ScriptIntentRequest{Intent: intent, Account: account, Script: scriptName, Hash: hash, Carrier: carrier, Notional: notionalEstimate})
}

// RealTradeBlock reports why trade-capable scripts cannot be activated or run on a real account right now
// ("" when a valid rule covers hash).
func (g *ScriptPreAuthGuard) RealTradeBlock(account, scriptName, hash string) string {
	if g == nil {
		return "script pre-authorization store is not installed"
	}
	if code, reason := g.gate(); code != "" {
		return reason
	}
	if len(g.ValidRulesFor(account, scriptName, hash)) == 0 {
		return "no valid pre-authorization rule for this script version; create one in the dashboard"
	}
	return ""
}

// ValidRulesFor lists rules that are active now and match the script hash.
func (g *ScriptPreAuthGuard) ValidRulesFor(account, scriptName, hash string) []ScriptPreAuth {
	rules, err := g.store.rulesFor(account, scriptName)
	if err != nil {
		return nil
	}
	nowMS := g.now().UnixMilli()
	var out []ScriptPreAuth
	for _, r := range rules {
		if r.Status == ScriptPreAuthActive && (hash == "" || r.Hash == hash) && nowMS >= r.ValidFromMS && nowMS < r.ValidUntilMS {
			out = append(out, r)
		}
	}
	return out
}

// ScriptPreAuthSummary is the Confirm preview text of the covering rules.
func (g *ScriptPreAuthGuard) ScriptPreAuthSummary(account, scriptName, hash string) (ids []string, summary string) {
	rules := g.ValidRulesFor(account, scriptName, hash)
	parts := make([]string, 0, len(rules))
	for _, r := range rules {
		ids = append(ids, r.ID)
		parts = append(parts, r.Summary())
	}
	return ids, strings.Join(parts, " | ")
}

// ValidateNew checks a rule before it is stored. Every rule is for a real
// account, so the validity window is capped at 7 days.
func (g *ScriptPreAuthGuard) ValidateNew(r *ScriptPreAuth) error {
	r.Script, r.Hash, r.Account = strings.TrimSpace(r.Script), strings.TrimSpace(r.Hash), strings.TrimSpace(r.Account)
	if r.Script == "" || r.Hash == "" || r.Account == "" {
		return errors.New("script, hash and account are required")
	}
	syms := make([]string, 0, len(r.Symbols))
	for _, s := range r.Symbols {
		if s = strings.TrimSpace(s); s != "" && !slices.Contains(syms, s) {
			syms = append(syms, s)
		}
	}
	if len(syms) == 0 {
		return errors.New("symbols must list at least one symbol (no wildcards)")
	}
	r.Symbols = syms
	if r.ReduceOnly {
		// reduce-only rules never enter, limits are informational
		r.MaxCost, r.DailyMaxNotional, r.DailyMaxCount = math.Max(r.MaxCost, 0), math.Max(r.DailyMaxNotional, 0), max(r.DailyMaxCount, 0)
	} else {
		for name, v := range map[string]float64{"max_cost": r.MaxCost, "daily_max_notional": r.DailyMaxNotional, "daily_max_count": float64(r.DailyMaxCount)} {
			if !(v > 0) || math.IsInf(v, 0) {
				return fmt.Errorf("%s must be a positive number", name)
			}
		}
		if r.DailyMaxNotional < r.MaxCost {
			return errors.New("daily_max_notional must be at least max_cost")
		}
	}
	now := g.now().UnixMilli()
	if r.ValidFromMS <= 0 {
		r.ValidFromMS = now
	}
	if r.ValidUntilMS <= r.ValidFromMS {
		return errors.New("valid_until must be after valid_from")
	}
	if r.ValidUntilMS <= now {
		return errors.New("valid_until is already in the past")
	}
	if time.Duration(r.ValidUntilMS-r.ValidFromMS)*time.Millisecond > ScriptPreAuthMaxValid {
		return errors.New("a rule on a real account is valid for at most 7 days")
	}
	return nil
}

// Create stores a validated rule created by a human.
func (g *ScriptPreAuthGuard) Create(r ScriptPreAuth, by string) (ScriptPreAuth, error) {
	if by == "" {
		return r, errors.New("creator is required")
	}
	if err := g.ValidateNew(&r); err != nil {
		return r, err
	}
	r.ID = "spa_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	r.CreatedBy, r.CreatedAtMS, r.Status = by, g.now().UnixMilli(), ScriptPreAuthActive
	r.RevokedBy, r.RevokedAtMS = "", 0
	if err := g.store.insert(r); err != nil {
		return r, err
	}
	return r, nil
}

// Revoke deactivates a rule (idempotent). Revoking only lowers privileges, so
// an Agent may call it.
func (g *ScriptPreAuthGuard) Revoke(id, by string) (ScriptPreAuth, error) {
	return g.store.revoke(id, by, g.now().UnixMilli())
}

// List returns rules (newest first) with today's usage. account/script empty = all.
func (g *ScriptPreAuthGuard) List(account, scriptName string, includeInactive bool) ([]ScriptPreAuth, error) {
	rules, err := g.store.list(account, scriptName)
	if err != nil {
		return nil, err
	}
	day, nowMS := g.now().UTC().Format("2006-01-02"), g.now().UnixMilli()
	out := rules[:0]
	for _, r := range rules {
		if r.Status == ScriptPreAuthActive && nowMS >= r.ValidUntilMS {
			r.Status = ScriptPreAuthExpired
		}
		if !includeInactive && r.Status != ScriptPreAuthActive {
			continue
		}
		r.UsedNotionalToday, r.UsedCountToday, _ = g.store.usage(r.ID, day)
		out = append(out, r)
	}
	return out, nil
}

// Get returns one rule.
func (g *ScriptPreAuthGuard) Get(id string) (ScriptPreAuth, error) {
	rules, err := g.List("", "", true)
	if err != nil {
		return ScriptPreAuth{}, err
	}
	for _, r := range rules {
		if r.ID == id {
			return r, nil
		}
	}
	return ScriptPreAuth{}, sql.ErrNoRows
}

type scriptPreAuthStore struct{ db *sql.DB }

const scriptPreAuthSchema = `
CREATE TABLE IF NOT EXISTS script_preauth (
    id TEXT PRIMARY KEY,
    account TEXT NOT NULL,
    script TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS script_preauth_lookup ON script_preauth (account, script, status);
CREATE TABLE IF NOT EXISTS script_preauth_usage (
    rule_id TEXT NOT NULL,
    day TEXT NOT NULL,
    notional REAL NOT NULL DEFAULT 0,
    cnt INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (rule_id, day)
);
CREATE TABLE IF NOT EXISTS script_orders (
    account TEXT NOT NULL,
    script TEXT NOT NULL,
    command_id TEXT NOT NULL,
    order_id INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (account, command_id)
);
CREATE INDEX IF NOT EXISTS script_orders_owner ON script_orders (account, script);
`

func openScriptPreAuthStore(dataDir string) (*scriptPreAuthStore, error) {
	if !filepath.IsAbs(dataDir) {
		return nil, errors.New("script pre-authorization store requires an absolute data directory")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(dataDir, scriptPreAuthFile)
	if f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600); err != nil {
		return nil, err
	} else if err = f.Close(); err != nil {
		return nil, err
	}
	_ = os.Chmod(path, 0o600)
	dbPath := filepath.ToSlash(path)
	if dbPath[0] != '/' {
		dbPath = "/" + dbPath
	}
	opts := url.Values{"mode": {"rw"}, "_pragma": {"busy_timeout(10000)", "synchronous(FULL)"}, "_txlock": {"immediate"}}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: dbPath, RawQuery: opts.Encode()}).String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	st := &scriptPreAuthStore{db: db}
	if err := st.Write(func(tx *sql.Tx) error { _, e := tx.Exec(scriptPreAuthSchema); return e }); err != nil {
		db.Close()
		return nil, err
	}
	return st, nil
}

// write runs apply in a BEGIN IMMEDIATE transaction.
func (s *scriptPreAuthStore) Write(apply func(*sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := apply(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *scriptPreAuthStore) insert(r ScriptPreAuth) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.Write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO script_preauth (id, account, script, status, created_at, payload) VALUES (?,?,?,?,?,?)`,
			r.ID, r.Account, r.Script, r.Status, r.CreatedAtMS, string(raw))
		return err
	})
}

func scanRules(rows *sql.Rows) ([]ScriptPreAuth, error) {
	defer rows.Close()
	var out []ScriptPreAuth
	for rows.Next() {
		var payload, status string
		if err := rows.Scan(&payload, &status); err != nil {
			return nil, err
		}
		var r ScriptPreAuth
		if err := json.Unmarshal([]byte(payload), &r); err != nil {
			return nil, err
		}
		r.Status = status
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *scriptPreAuthStore) rulesFor(account, scriptName string) ([]ScriptPreAuth, error) {
	rows, err := s.db.Query(`SELECT payload, status FROM script_preauth WHERE account=? AND script=? ORDER BY created_at DESC, id`, account, scriptName)
	if err != nil {
		return nil, err
	}
	return scanRules(rows)
}

func (s *scriptPreAuthStore) list(account, scriptName string) ([]ScriptPreAuth, error) {
	q, args := `SELECT payload, status FROM script_preauth WHERE 1=1`, []any{}
	if account != "" {
		q += ` AND account=?`
		args = append(args, account)
	}
	if scriptName != "" {
		q += ` AND script=?`
		args = append(args, scriptName)
	}
	rows, err := s.db.Query(q+` ORDER BY created_at DESC, id`, args...)
	if err != nil {
		return nil, err
	}
	return scanRules(rows)
}

func (s *scriptPreAuthStore) revoke(id, by string, nowMS int64) (ScriptPreAuth, error) {
	var out ScriptPreAuth
	err := s.Write(func(tx *sql.Tx) error {
		var payload string
		if err := tx.QueryRow(`SELECT payload FROM script_preauth WHERE id=?`, id).Scan(&payload); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(payload), &out); err != nil {
			return err
		}
		if out.Status != ScriptPreAuthRevoked {
			out.Status, out.RevokedBy, out.RevokedAtMS = ScriptPreAuthRevoked, by, nowMS
		}
		raw, _ := json.Marshal(out)
		_, err := tx.Exec(`UPDATE script_preauth SET status=?, payload=? WHERE id=?`, out.Status, string(raw), id)
		return err
	})
	return out, err
}

func (s *scriptPreAuthStore) usage(id, day string) (notional float64, count int, err error) {
	err = s.db.QueryRow(`SELECT notional, cnt FROM script_preauth_usage WHERE rule_id=? AND day=?`, id, day).Scan(&notional, &count)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

// reserve checks the daily limits and increments the usage in one immediate
// transaction. A non-empty code means the limit would be exceeded.
func (s *scriptPreAuthStore) reserve(r ScriptPreAuth, day string, n float64) (code, reason string, err error) {
	err = s.Write(func(tx *sql.Tx) error {
		var used float64
		var cnt int
		qerr := tx.QueryRow(`SELECT notional, cnt FROM script_preauth_usage WHERE rule_id=? AND day=?`, r.ID, day).Scan(&used, &cnt)
		if qerr != nil && !errors.Is(qerr, sql.ErrNoRows) {
			return qerr
		}
		if cnt+1 > r.DailyMaxCount {
			code, reason = DenyDailyCount, fmt.Sprintf("daily count %d of rule %s is used up", r.DailyMaxCount, r.ID)
			return nil
		}
		if used+n > r.DailyMaxNotional+1e-9 {
			code, reason = DenyDailyNotional, fmt.Sprintf("daily notional %g of rule %s would be exceeded (used %g, intent %g)", r.DailyMaxNotional, r.ID, used, n)
			return nil
		}
		_, err := tx.Exec(`INSERT INTO script_preauth_usage (rule_id, day, notional, cnt) VALUES (?,?,?,1)
ON CONFLICT(rule_id, day) DO UPDATE SET notional=notional+excluded.notional, cnt=cnt+1`, r.ID, day, n)
		return err
	})
	return
}

func (s *scriptPreAuthStore) release(id, day string, n float64, count int) error {
	return s.Write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE script_preauth_usage SET notional=MAX(0, notional-?), cnt=MAX(0, cnt-?) WHERE rule_id=? AND day=?`, n, count, id, day)
		return err
	})
}
