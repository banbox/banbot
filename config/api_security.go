package config

import (
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"strings"

	"github.com/banbox/banexg/log"
)

// MinJWTSecretLen is the recommended minimum length of api_server.jwt_secret_key.
const MinJWTSecretLen = 32

// Defaults of the login guard.
const (
	DefaultLoginMaxFailures    = 5
	DefaultLoginWindowSeconds  = 900
	DefaultLoginLockSeconds    = 30
	DefaultLoginMaxLockSeconds = 3600
	DefaultLoginGlobalPerMin   = 120
)

// Defaults and limits of the built-in proof-of-work captcha.
const (
	DefaultPowMaxNumber          = 300000
	MinPowMaxNumber              = 1000
	MaxPowMaxNumber              = 5_000_000
	DefaultPowTTLSeconds         = 120
	MinPowTTLSeconds             = 30
	MaxPowTTLSeconds             = 600
	DefaultPowChallengePerMinute = 30
)

// Resolved returns a copy with zero values replaced by defaults.
func (p PowCaptchaConfig) Resolved() PowCaptchaConfig {
	if p.MaxNumber <= 0 {
		p.MaxNumber = DefaultPowMaxNumber
	}
	if p.TTLSeconds <= 0 {
		p.TTLSeconds = DefaultPowTTLSeconds
	}
	if p.ChallengePerMinute <= 0 {
		p.ChallengePerMinute = DefaultPowChallengePerMinute
	}
	return p
}

// Resolved returns a copy with zero values replaced by defaults.
func (g LoginGuardConfig) Resolved() LoginGuardConfig {
	if g.MaxFailures <= 0 {
		g.MaxFailures = DefaultLoginMaxFailures
	}
	if g.WindowSeconds <= 0 {
		g.WindowSeconds = DefaultLoginWindowSeconds
	}
	if g.LockSeconds <= 0 {
		g.LockSeconds = DefaultLoginLockSeconds
	}
	if g.MaxLockSeconds <= 0 {
		g.MaxLockSeconds = DefaultLoginMaxLockSeconds
	}
	if g.MaxLockSeconds < g.LockSeconds {
		g.MaxLockSeconds = g.LockSeconds
	}
	if g.GlobalPerMin <= 0 {
		g.GlobalPerMin = DefaultLoginGlobalPerMin
	}
	return g
}

// ResolveSecret returns the Turnstile secret: the env var named by secret_env wins over secret_key.
func (t TurnstileConfig) ResolveSecret() string {
	if name := strings.TrimSpace(t.SecretEnv); name != "" {
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			return v
		}
	}
	return strings.TrimSpace(t.SecretKey)
}

// Validate checks the security related api_server options. It returns an error for settings that
// would silently disable protection (for example Turnstile enabled without a secret).
func (c *APIServerConfig) Validate() error {
	if c == nil {
		return nil
	}
	if c.PowCaptcha.Enable && c.Turnstile.Enable {
		return fmt.Errorf("api_server.pow_captcha.enable and api_server.turnstile.enable cannot both be true: choose one captcha")
	}
	if c.Turnstile.Enable {
		if strings.TrimSpace(c.Turnstile.SiteKey) == "" {
			return fmt.Errorf("api_server.turnstile.site_key is required when turnstile.enable is true")
		}
		if c.Turnstile.ResolveSecret() == "" {
			return fmt.Errorf("api_server.turnstile requires a secret: set secret_env (environment variable %q is empty or unset) or secret_key", c.Turnstile.SecretEnv)
		}
	}
	if p := c.PowCaptcha; p.MaxNumber != 0 && (p.MaxNumber < MinPowMaxNumber || p.MaxNumber > MaxPowMaxNumber) {
		return fmt.Errorf("api_server.pow_captcha.max_number must be within [%d, %d]", MinPowMaxNumber, MaxPowMaxNumber)
	}
	if p := c.PowCaptcha; p.TTLSeconds != 0 && (p.TTLSeconds < MinPowTTLSeconds || p.TTLSeconds > MaxPowTTLSeconds) {
		return fmt.Errorf("api_server.pow_captcha.ttl_seconds must be within [%d, %d]", MinPowTTLSeconds, MaxPowTTLSeconds)
	}
	if c.PowCaptcha.ChallengePerMinute < 0 {
		return fmt.Errorf("api_server.pow_captcha.challenge_per_minute must not be negative")
	}
	if h := strings.TrimSpace(c.TrustedProxyHeader); h != "" {
		for _, r := range h {
			if !(r == '-' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
				return fmt.Errorf("api_server.trusted_proxy_header %q is not a valid header name", c.TrustedProxyHeader)
			}
		}
	}
	for i, user := range c.Users {
		if user != nil && looksPaired(user.Username) {
			return fmt.Errorf("api_server.users[%d]: the user name %q is reserved: %q names paired AI client keys", i, user.Username, PairedPrincipalPrefix)
		}
	}
	if err := c.MCP.Approvals.ValidateStatic(); err != nil {
		return err
	}
	if link := c.MCP.GatewayLink; link != nil && link.DashboardURL != "" && !ValidDashboardURL(link.HelloDashboardURL()) {
		return fmt.Errorf("api_server.mcp.gateway_link.dashboard_url must be a bare https:// origin (http:// only for loopback) of at most %d characters, got %q",
			MaxDashboardURLLen, link.DashboardURL)
	}
	g := c.LoginGuard
	if g.MaxFailures < 0 || g.WindowSeconds < 0 || g.LockSeconds < 0 || g.MaxLockSeconds < 0 || g.GlobalPerMin < 0 {
		return fmt.Errorf("api_server.login_guard values must not be negative")
	}
	return nil
}

// LogSecurityWarnings logs weak-credential warnings (short JWT secret; plaintext passwords are warned about at startup including account-level ones).
func (c *APIServerConfig) LogSecurityWarnings() {
	if c == nil {
		return
	}
	if s := strings.TrimSpace(c.JWTSecretKey); s != "" && len(s) < MinJWTSecretLen {
		log.Warn("api_server.jwt_secret_key is shorter than 32 characters and can be brute-forced; use a random value, e.g. `openssl rand -base64 48`")
	}
	if (c.Turnstile.Enable || c.PowCaptcha.Enable) && c.TrustedProxyHeader == "" {
		log.Info("api_server captcha enabled; behind Cloudflare or a reverse proxy also set api_server.trusted_proxy_header so rate limits use the real client IP")
	}
}

// DashboardOrigin is the configured public address of the dashboard, or "" when none is set: links handed out
// of the dashboard are only absolute with it.
func (c LiveMCPConfig) DashboardOrigin() string {
	if c.GatewayLink == nil {
		return ""
	}
	return c.GatewayLink.HelloDashboardURL()
}

// MaxDashboardURLLen bounds a dashboard origin.
const MaxDashboardURLLen = 256

// HelloDashboardURL is the dashboard origin the robot announces to the gateway: dashboard_url without trailing slashes.
func (g GatewayLinkConfig) HelloDashboardURL() string { return strings.TrimRight(g.DashboardURL, "/") }

// ValidDashboardURL is the rule for a dashboard origin, shared by the configuration check, the robot's gateway
// link and the gateway that accepts or rejects the announcement: a bare origin (no credentials, query,
// fragment or path), https, or http only for loopback.
func ValidDashboardURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(raw) > MaxDashboardURLLen ||
		u.Path != "" && u.Path != "/" {
		return false
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	return u.Scheme == "https" || u.Scheme == "http" && (ip.IsLoopback() || u.Hostname() == "localhost")
}
