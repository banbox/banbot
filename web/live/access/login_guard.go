package access

import (
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
)

// Upper bound of tracked keys per dimension; keeps memory bounded when attackers rotate IPs or usernames.
const GuardMaxEntries = 10000

const guardMaxKeyLen = 128

type guardEntry struct {
	failures    int
	windowStart time.Time
	lockedUntil time.Time
	level       int // number of lockouts so far, drives exponential backoff
	lastSeen    time.Time
}

// loginGuard is an in-process failure counter with exponential lockout and a global attempt limiter.
type loginGuard struct {
	mu    sync.Mutex
	Now   func() time.Time
	Ips   map[string]*guardEntry
	Users map[string]*guardEntry
	// trusted are the sources (ip and user) that proved the password recently, with the time of that proof.
	trusted   map[string]time.Time
	minute    time.Time
	minuteCnt int
}

func NewLoginGuard() *loginGuard {
	return &loginGuard{Now: time.Now, Ips: map[string]*guardEntry{}, Users: map[string]*guardEntry{}}
}

func normGuardUser(name string) string {
	name = strings.ToLower(strings.TrimSpace(name))
	if len(name) > guardMaxKeyLen {
		name = name[:guardMaxKeyLen]
	}
	return name
}

// allow registers one attempt against the global limiter and checks active locks for ip and user.
// It returns the seconds to wait (>0) when the attempt must be refused.
func (g *loginGuard) Allow(cfg config.LoginGuardConfig, ip, user string) (wait int, global bool) {
	cfg = cfg.Resolved()
	now := g.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if wait := g.tickGlobalLocked(cfg, now); wait > 0 {
		return wait, true
	}
	var until time.Time
	if e := g.Ips[ip]; e != nil && e.lockedUntil.After(until) {
		until = e.lockedUntil
	}
	if user != "" {
		if e := g.Users[normGuardUser(user)]; e != nil && e.lockedUntil.After(until) {
			until = e.lockedUntil
		}
	}
	if until.After(now) {
		return ceilSec(until.Sub(now)), false
	}
	return 0, false
}

// tickGlobalLocked counts one request against the site-wide per-minute budget; it returns the seconds to wait
// when the budget is exhausted. g.mu must be held.
func (g *loginGuard) tickGlobalLocked(cfg config.LoginGuardConfig, now time.Time) int {
	if now.Sub(g.minute) >= time.Minute || now.Before(g.minute) {
		g.minute, g.minuteCnt = now, 0
	}
	g.minuteCnt++
	if g.minuteCnt > cfg.GlobalPerMin {
		return ceilSec(g.minute.Add(time.Minute).Sub(now))
	}
	return 0
}

// allowGlobal counts one request (for example a captcha challenge) against the global limiter only.
func (g *loginGuard) allowGlobal(cfg config.LoginGuardConfig) int {
	cfg = cfg.Resolved()
	now := g.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.tickGlobalLocked(cfg, now)
}

// ipPenalty returns the escalation exponent (0..3) of an IP from its recent failures: one step per lockout
// so far plus one per ceil(max_failures/2) failures in the current window. Entries idle for longer than
// the failure window do not count.
func (g *loginGuard) ipPenalty(cfg config.LoginGuardConfig, ip string) int {
	cfg = cfg.Resolved()
	now := g.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.Ips[ip]
	if e == nil || now.Sub(e.lastSeen) > time.Duration(cfg.WindowSeconds)*time.Second {
		return 0
	}
	step := (cfg.MaxFailures + 1) / 2
	if step < 1 {
		step = 1
	}
	n := e.level + e.failures/step
	if n > 3 {
		n = 3
	}
	return n
}

func ceilSec(d time.Duration) int {
	s := int((d + time.Second - 1) / time.Second)
	if s < 1 {
		s = 1
	}
	return s
}

// fail records a failed credential check. It returns the lock seconds when a lockout started (0 otherwise).
func (g *loginGuard) Fail(cfg config.LoginGuardConfig, ip, user string) int {
	cfg = cfg.Resolved()
	now := g.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	lock := g.failKey(g.Ips, cfg, ip, now)
	if user != "" {
		if l := g.failKey(g.Users, cfg, normGuardUser(user), now); l > lock {
			lock = l
		}
	}
	return lock
}

func (g *loginGuard) failKey(m map[string]*guardEntry, cfg config.LoginGuardConfig, key string, now time.Time) int {
	e := m[key]
	if e == nil {
		if len(m) >= GuardMaxEntries && !g.makeRoom(m, cfg, now) {
			return 0
		}
		e = &guardEntry{windowStart: now}
		m[key] = e
	}
	window := time.Duration(cfg.WindowSeconds) * time.Second
	if now.Sub(e.windowStart) > window && !e.lockedUntil.After(now) {
		e.failures, e.windowStart = 0, now
		if now.Sub(e.lastSeen) > window {
			e.level = 0
		}
	}
	e.lastSeen = now
	e.failures++
	if e.failures < cfg.MaxFailures {
		return 0
	}
	d := time.Duration(cfg.LockSeconds) * time.Second
	for i := 0; i < e.level && d < time.Duration(cfg.MaxLockSeconds)*time.Second; i++ {
		d *= 2
	}
	if max := time.Duration(cfg.MaxLockSeconds) * time.Second; d > max {
		d = max
	}
	e.level++
	e.failures, e.windowStart = 0, now
	e.lockedUntil = now.Add(d)
	return int(d / time.Second)
}

// makeRoom drops expired entries, then the oldest unlocked ones. It reports whether a slot is free.
func (g *loginGuard) makeRoom(m map[string]*guardEntry, cfg config.LoginGuardConfig, now time.Time) bool {
	idle := time.Duration(cfg.WindowSeconds) * time.Second
	for k, e := range m {
		if !e.lockedUntil.After(now) && now.Sub(e.lastSeen) > idle {
			delete(m, k)
		}
	}
	if len(m) < GuardMaxEntries {
		return true
	}
	// still full: evict a batch of the least recently seen unlocked entries
	target := GuardMaxEntries / 10
	for ; target > 0; target-- {
		var oldK string
		var oldT time.Time
		for k, e := range m {
			if e.lockedUntil.After(now) {
				continue
			}
			if oldK == "" || e.lastSeen.Before(oldT) {
				oldK, oldT = k, e.lastSeen
			}
		}
		if oldK == "" {
			break
		}
		delete(m, oldK)
	}
	return len(m) < GuardMaxEntries
}

// success clears the counters of the ip and user.
func (g *loginGuard) Success(ip, user string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.Ips, ip)
	if user != "" {
		delete(g.Ips, trustKey(ip, user))
		delete(g.Users, normGuardUser(user))
	}
}

// trustTTL is how long a password proof keeps a source out of the lockouts that other sources cause.
const trustTTL = 30 * 24 * time.Hour

func trustKey(ip, user string) string { return "trusted\x00" + ip + "\x00" + normGuardUser(user) }

// Trust records that the source (ip and user) proved the user's password now.
func (g *loginGuard) Trust(ip, user string) {
	now := g.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.trusted == nil {
		g.trusted = map[string]time.Time{}
	}
	if len(g.trusted) >= GuardMaxEntries {
		for k, at := range g.trusted {
			if now.Sub(at) > trustTTL || len(g.trusted) >= GuardMaxEntries {
				delete(g.trusted, k)
			}
		}
	}
	g.trusted[trustKey(ip, user)] = now
}

func (g *loginGuard) isTrusted(ip, user string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	at, ok := g.trusted[trustKey(ip, user)]
	return ok && g.Now().Sub(at) <= trustTTL
}

// AllowRecheck is Allow for a password re-check of a logged-in user. A source that proved this password recently
// is held back only by its own failures: somebody else holding a token of the user (or flooding the limiter)
// cannot lock the administrator out of resetting the kill switch or unfreezing the account. Every other source
// is locked by the user's failures wherever they came from, so rotating addresses does not help guessing.
func (g *loginGuard) AllowRecheck(cfg config.LoginGuardConfig, ip, user string) int {
	if !g.isTrusted(ip, user) {
		wait, _ := g.Allow(cfg, ip, user)
		return wait
	}
	now := g.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if e := g.Ips[trustKey(ip, user)]; e != nil && e.lockedUntil.After(now) {
		return ceilSec(e.lockedUntil.Sub(now))
	}
	return 0
}

// FailRecheck is Fail for a password re-check: a trusted source counts its own failures only.
func (g *loginGuard) FailRecheck(cfg config.LoginGuardConfig, ip, user string) {
	if !g.isTrusted(ip, user) {
		g.Fail(cfg, ip, user)
		return
	}
	cfg = cfg.Resolved()
	now := g.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failKey(g.Ips, cfg, trustKey(ip, user), now)
}

// loginGuard returns the login limiter bound to the handler set.
func (h *Access) LoginLimiter() *loginGuard {
	h.guardMu.Lock()
	defer h.guardMu.Unlock()
	if h.loginGuard == nil {
		h.loginGuard = NewLoginGuard()
	}
	return h.loginGuard
}

// stratLimiter is separate so strat_call token guessing does not consume login quotas.
func (h *Access) stratLimiter() *loginGuard {
	h.guardMu.Lock()
	defer h.guardMu.Unlock()
	if h.stratGuard == nil {
		h.stratGuard = NewLoginGuard()
	}
	return h.stratGuard
}

// RecheckLimiter is the failure limiter of password re-checks by logged-in users, with its configuration.
// It is separate from the login limiter so anonymous login failures cannot block an administrator's
// decisions, nor the other way round.
func (h *Access) RecheckLimiter() (*loginGuard, config.LoginGuardConfig) {
	cfg := h.guardConfig()
	h.guardMu.Lock()
	defer h.guardMu.Unlock()
	if h.recheck == nil {
		h.recheck = NewLoginGuard()
	}
	return h.recheck, cfg
}

func (h *Access) guardConfig() config.LoginGuardConfig {
	if cfg := h.ConfigView(); cfg != nil && cfg.APIServer != nil {
		return cfg.APIServer.LoginGuard
	}
	return config.LoginGuardConfig{}
}
