package live

import (
	"net"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/gofiber/fiber/v2"
)

// Upper bound of tracked keys per dimension; keeps memory bounded when attackers rotate IPs or usernames.
const guardMaxEntries = 10000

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
	mu        sync.Mutex
	now       func() time.Time
	ips       map[string]*guardEntry
	users     map[string]*guardEntry
	minute    time.Time
	minuteCnt int
}

func newLoginGuard() *loginGuard {
	return &loginGuard{now: time.Now, ips: map[string]*guardEntry{}, users: map[string]*guardEntry{}}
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
func (g *loginGuard) allow(cfg config.LoginGuardConfig, ip, user string) (wait int, global bool) {
	cfg = cfg.Resolved()
	now := g.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if wait := g.tickGlobalLocked(cfg, now); wait > 0 {
		return wait, true
	}
	var until time.Time
	if e := g.ips[ip]; e != nil && e.lockedUntil.After(until) {
		until = e.lockedUntil
	}
	if user != "" {
		if e := g.users[normGuardUser(user)]; e != nil && e.lockedUntil.After(until) {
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
	now := g.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.tickGlobalLocked(cfg, now)
}

// ipPenalty returns the escalation exponent (0..3) of an IP from its recent failures: one step per lockout
// so far plus one per ceil(max_failures/2) failures in the current window. Entries idle for longer than
// the failure window do not count.
func (g *loginGuard) ipPenalty(cfg config.LoginGuardConfig, ip string) int {
	cfg = cfg.Resolved()
	now := g.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.ips[ip]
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
func (g *loginGuard) fail(cfg config.LoginGuardConfig, ip, user string) int {
	cfg = cfg.Resolved()
	now := g.now()
	g.mu.Lock()
	defer g.mu.Unlock()
	lock := g.failKey(g.ips, cfg, ip, now)
	if user != "" {
		if l := g.failKey(g.users, cfg, normGuardUser(user), now); l > lock {
			lock = l
		}
	}
	return lock
}

func (g *loginGuard) failKey(m map[string]*guardEntry, cfg config.LoginGuardConfig, key string, now time.Time) int {
	e := m[key]
	if e == nil {
		if len(m) >= guardMaxEntries && !g.makeRoom(m, cfg, now) {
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
	if len(m) < guardMaxEntries {
		return true
	}
	// still full: evict a batch of the least recently seen unlocked entries
	target := guardMaxEntries / 10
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
	return len(m) < guardMaxEntries
}

// success clears the counters of the ip and user.
func (g *loginGuard) success(ip, user string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.ips, ip)
	if user != "" {
		delete(g.users, normGuardUser(user))
	}
}

var (
	guardMu     sync.Mutex
	loginGuards = map[*apiHandlers]*loginGuard{}
	stratGuards = map[*apiHandlers]*loginGuard{}
)

// loginGuard returns the login limiter bound to the handler set.
func (h *apiHandlers) loginLimiter() *loginGuard {
	guardMu.Lock()
	defer guardMu.Unlock()
	g := loginGuards[h]
	if g == nil {
		g = newLoginGuard()
		loginGuards[h] = g
	}
	return g
}

// stratLimiter is separate so strat_call token guessing does not consume login quotas.
func (h *apiHandlers) stratLimiter() *loginGuard {
	guardMu.Lock()
	defer guardMu.Unlock()
	g := stratGuards[h]
	if g == nil {
		g = newLoginGuard()
		stratGuards[h] = g
	}
	return g
}

func (h *apiHandlers) guardConfig() config.LoginGuardConfig {
	if cfg := h.configView(); cfg != nil && cfg.APIServer != nil {
		return cfg.APIServer.LoginGuard
	}
	return config.LoginGuardConfig{}
}

// clientIP returns the caller IP. The configured trusted_proxy_header is honoured only when set; for
// multi-valued headers (X-Forwarded-For) the right-most entry, appended by the trusted proxy, is used.
func (h *apiHandlers) clientIP(c *fiber.Ctx) string {
	if cfg := h.configView(); cfg != nil && cfg.APIServer != nil {
		if name := strings.TrimSpace(cfg.APIServer.TrustedProxyHeader); name != "" {
			if v := strings.TrimSpace(c.Get(name)); v != "" {
				if i := strings.LastIndex(v, ","); i >= 0 {
					v = strings.TrimSpace(v[i+1:])
				}
				if ip := net.ParseIP(v); ip != nil {
					return ip.String()
				}
			}
		}
	}
	return c.IP()
}
