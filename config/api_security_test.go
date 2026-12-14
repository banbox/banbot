package config

import (
	"strings"
	"testing"
)

func TestAPIServerValidate(t *testing.T) {
	t.Setenv("TS_SECRET_TEST", "env-secret")
	cases := []struct {
		name string
		cfg  APIServerConfig
		ok   bool
	}{
		{"off", APIServerConfig{}, true},
		{"no site key", APIServerConfig{Turnstile: TurnstileConfig{Enable: true, SecretKey: "s"}}, false},
		{"no secret", APIServerConfig{Turnstile: TurnstileConfig{Enable: true, SiteKey: "k"}}, false},
		{"unset env", APIServerConfig{Turnstile: TurnstileConfig{Enable: true, SiteKey: "k", SecretEnv: "TS_NOPE_X"}}, false},
		{"env", APIServerConfig{Turnstile: TurnstileConfig{Enable: true, SiteKey: "k", SecretEnv: "TS_SECRET_TEST"}}, true},
		{"key", APIServerConfig{Turnstile: TurnstileConfig{Enable: true, SiteKey: "k", SecretKey: "s"}}, true},
		{"bad header", APIServerConfig{TrustedProxyHeader: "X-A b"}, false},
		{"good header", APIServerConfig{TrustedProxyHeader: "CF-Connecting-IP"}, true},
		{"negative", APIServerConfig{LoginGuard: LoginGuardConfig{MaxFailures: -1}}, false},
		{"pow defaults", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true}}, true},
		{"pow custom", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true, MaxNumber: 5_000_000, TTLSeconds: 600, ChallengePerMinute: 5}}, true},
		{"pow + turnstile", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true}, Turnstile: TurnstileConfig{Enable: true, SiteKey: "k", SecretKey: "s"}}, false},
		{"pow off + turnstile", APIServerConfig{PowCaptcha: PowCaptchaConfig{MaxNumber: 5000}, Turnstile: TurnstileConfig{Enable: true, SiteKey: "k", SecretKey: "s"}}, true},
		{"pow max too small", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true, MaxNumber: 999}}, false},
		{"pow max too big", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true, MaxNumber: 5_000_001}}, false},
		{"pow ttl too small", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true, TTLSeconds: 29}}, false},
		{"pow ttl too big", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true, TTLSeconds: 601}}, false},
		{"pow negative rate", APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true, ChallengePerMinute: -1}}, false},
	}
	for _, c := range cases {
		if err := c.cfg.Validate(); (err == nil) != c.ok {
			t.Fatalf("%s: err=%v", c.name, err)
		}
	}
	ts := TurnstileConfig{SecretEnv: "TS_SECRET_TEST", SecretKey: "file"}
	if ts.ResolveSecret() != "env-secret" {
		t.Fatal("env must win")
	}
	d := LoginGuardConfig{}.Resolved()
	if d.MaxFailures != 5 || d.WindowSeconds != 900 || d.LockSeconds != 30 || d.MaxLockSeconds != 3600 || d.GlobalPerMin != 120 {
		t.Fatalf("defaults %+v", d)
	}
	p := PowCaptchaConfig{}.Resolved()
	if p.MaxNumber != 300000 || p.TTLSeconds != 120 || p.ChallengePerMinute != 30 {
		t.Fatalf("pow defaults %+v", p)
	}
	err := (&APIServerConfig{PowCaptcha: PowCaptchaConfig{Enable: true}, Turnstile: TurnstileConfig{Enable: true}}).Validate()
	if err == nil || !strings.Contains(err.Error(), "cannot both be true") {
		t.Fatalf("mutual exclusion error: %v", err)
	}
}

func TestValidDashboardURLAndGatewayLinkCheck(t *testing.T) {
	for raw, want := range map[string]bool{
		"https://bot.example.net": true, "https://bot.example.net/": true, "http://127.0.0.1:8000": true, "http://localhost": true,
		"http://bot.example.net": false, "https://bot.example.net/ui": false, "https://bot.example.net/?a=1": false,
		"https://u:p@bot.example.net": false, "javascript:alert(1)": false, "https://" + strings.Repeat("a", MaxDashboardURLLen) + ".net": false,
	} {
		if got := ValidDashboardURL(raw); got != want {
			t.Errorf("ValidDashboardURL(%q) = %v, want %v", raw, got, want)
		}
	}
	api := &APIServerConfig{}
	api.MCP.GatewayLink = &GatewayLinkConfig{DashboardURL: "http://bot.example.net"}
	if err := api.Validate(); err == nil || !strings.Contains(err.Error(), "gateway_link.dashboard_url") {
		t.Fatalf("a dashboard_url the gateway rejects must fail the configuration check: %v", err)
	}
	api.MCP.GatewayLink.DashboardURL = "https://bot.example.net//"
	if err := api.Validate(); err != nil {
		t.Fatalf("trailing slashes are trimmed before the announcement: %v", err)
	}
}
