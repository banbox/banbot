package access

import (
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
)

// Failed password re-checks must not lock the administrator out from a source that proved the password, while
// guessing from new sources stays bounded.
func TestRecheckLockoutSparesTrustedSources(t *testing.T) {
	g := NewLoginGuard()
	now := time.Unix(1_700_000_000, 0)
	g.Now = func() time.Time { return now }
	var cfg config.LoginGuardConfig // 5 failures, 30s lock
	g.Trust("10.0.0.1", "admin")
	for range 5 {
		g.FailRecheck(cfg, "203.0.113.9", "admin") // somebody with a stolen token
	}
	if g.AllowRecheck(cfg, "203.0.113.9", "admin") == 0 || g.AllowRecheck(cfg, "198.51.100.7", "admin") == 0 {
		t.Fatal("the guessing source and fresh sources must be locked")
	}
	if wait := g.AllowRecheck(cfg, "10.0.0.1", "admin"); wait != 0 {
		t.Fatalf("the administrator's own source is locked for %ds", wait)
	}
	// flooding the site-wide budget does not hold the trusted source back either
	for i := range 200 {
		g.AllowRecheck(cfg, fmt.Sprintf("198.51.100.%d", i), "other")
	}
	if wait := g.AllowRecheck(cfg, "10.0.0.1", "admin"); wait != 0 {
		t.Fatalf("global flood locks the trusted source for %ds", wait)
	}
	// its own failures still lock it
	for range 5 {
		g.FailRecheck(cfg, "10.0.0.1", "admin")
	}
	if g.AllowRecheck(cfg, "10.0.0.1", "admin") == 0 {
		t.Fatal("a trusted source can guess without limit")
	}
	now = now.Add(trustTTL + time.Minute)
	for range 5 {
		g.FailRecheck(cfg, "203.0.113.9", "admin")
	}
	if g.AllowRecheck(cfg, "10.0.0.1", "admin") == 0 {
		t.Fatal("trust must expire")
	}
}
