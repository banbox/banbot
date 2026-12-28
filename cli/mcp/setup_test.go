package mcp

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp/pairing"
)

func TestSetupDryRunApplyAndRepeat(t *testing.T) {
	dir := workspace(t)
	local := filepath.Join(dir, "config.local.yml")
	original := read(t, local)
	out, _, err := runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--client", "claude-code")
	if err != nil || read(t, local) != original {
		t.Fatalf("a preview must not write: %v\n%s", err, out)
	}
	for _, want := range []string{"principal agent:*", "ETH/USDT:USDT", "Nothing was written", "Expected trade: works",
		"bot mcp connect <code> --client claude-code --from http://127.0.0.1:8001 --apply", "jwt_secret_key: <redacted>"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "$2a$") {
		t.Error("the preview printed a password")
	}

	if out, _, err = runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--apply"); err != nil {
		t.Fatalf("apply: %v\n%s", err, out)
	}
	written := read(t, local)
	for _, kept := range strings.Split(strings.TrimSpace(original), "\n") {
		if strings.HasPrefix(strings.TrimSpace(kept), "#") && !strings.Contains(written, strings.TrimSpace(kept)) {
			t.Errorf("the patch lost the comment %q", kept)
		}
	}
	backups, _ := filepath.Glob(local + ".bak-*")
	if len(backups) != 1 || read(t, backups[0]) != original {
		t.Fatalf("backup: %v", backups)
	}
	r, code := report(t, dir, "--expect", "trade")
	if code != 0 || !*r.ExpectOK {
		t.Fatalf("expect trade: %d %+v", code, r.Problems)
	}
	a := r.Accounts[0]
	rule := a.Principals[0].Rule
	if !a.ApprovalsOn || a.Notification.CanReachHuman || len(a.ScriptActions) != 0 ||
		!slices.Equal(a.Principals[0].Allowed, []string{"close_order", "force_enter"}) {
		t.Fatalf("account: %+v", a)
	}
	// stake 200: entry S, close 2S, hourly 3 orders
	if rule.MaxOrder["legal"] != 200 || rule.MaxOrder["USDT"] != 400 || rule.MaxCumulative["legal"] != 600 ||
		rule.MaxCumulative["USDT"] != 1200 || rule.MaxCalls != 6 || rule.MaxInFlight != 1 ||
		!slices.Equal(rule.Pairs, []string{"ETH/USDT:USDT"}) || !slices.Equal(rule.Strategies, []string{"examples:ma_cross"}) {
		t.Fatalf("rule: %+v", rule)
	}

	out, _, err = runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--apply")
	if err != nil || !strings.Contains(out, "No change") || read(t, local) != written {
		t.Fatalf("second run: %v\n%s", err, out)
	}
	// another cap does not silently replace the rule
	out, _, err = runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--max-order", "50", "--apply")
	if err != nil || read(t, local) != written || !strings.Contains(out, "--replace-rule") {
		t.Fatalf("kept rule: %v\n%s", err, out)
	}
	if out, _, err = runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--max-order", "50", "--replace-rule", "--apply"); err != nil {
		t.Fatalf("replace: %v\n%s", err, out)
	}
	if r, _ = report(t, dir); r.Accounts[0].Principals[0].Rule.MaxOrder["legal"] != 50 {
		t.Fatalf("replaced: %+v", r.Accounts[0].Principals[0].Rule)
	}
}

func TestSetupExitOnlyAndKey(t *testing.T) {
	dir := workspace(t)
	store, err := pairing.OpenStore(connect.StorePath(dir), pairing.Policy{})
	if err != nil {
		t.Fatal(err)
	}
	secret, view, err := store.CreateToken(pairing.Creator{Name: "ban", Human: true, MaxLevel: pairing.LevelTrade},
		pairing.Spec{Label: "desk", Level: pairing.LevelOperate, Audience: pairing.AudienceLive, Scope: []string{"default"}, TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	out, _, err := runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "BTC/USDT", "--exit-only", "--key", view.ID, "--apply")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	r, code := report(t, dir, "--expect", "operate")
	if code != 0 || len(r.Keys) != 1 || r.Keys[0].Label != "desk" || r.Server.MCPLevel != "operate" {
		t.Fatalf("%d %+v", code, r)
	}
	if _, code = report(t, dir, "--expect", "trade"); code != 2 {
		t.Fatal("trade must not work with exit-only")
	}
	key := r.Accounts[0].Principals[1]
	if key.Principal != "agent:"+view.ID || !slices.Equal(key.Allowed, []string{"close_order"}) ||
		len(r.Accounts[0].Principals[0].Allowed) != 0 || !slices.Equal(key.Rule.Pairs, []string{"BTC/USDT:USDT"}) {
		t.Fatalf("principals: %+v", r.Accounts[0].Principals)
	}
	out, _, _ = runMCPCommand(t, "status", "--datadir", dir)
	if strings.Contains(out, secret) || !strings.Contains(out, `Key `+view.ID+` "desk"`) {
		t.Fatalf("key listing:\n%s", out)
	}
}

func TestSetupRefusesRealAccounts(t *testing.T) {
	dir := workspace(t)
	local := filepath.Join(dir, "config.local.yml")
	edit(t, dir, "config.yml", "env: dry_run", "env: prod")
	original := read(t, local)
	for _, args := range [][]string{{}, {"--allow-real"}} {
		out, _, err := runMCPCommand(t, append([]string{"setup", "--datadir", dir, "--pairs", "ETH", "--apply"}, args...)...)
		if err == nil || read(t, local) != original {
			t.Fatalf("real account %v: %v\n%s", args, err, out)
		}
	}
	edit(t, dir, "config.yml", "env: prod", "env: test")
	if _, _, err := runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--apply"); err == nil ||
		!strings.Contains(err.Error(), "allow_real_account") {
		t.Fatalf("testnet without the engine's gate: %v", err)
	}
	// with the gate set by the owner, the rule carries the real-account limits
	edit(t, dir, "config.local.yml", "api_server:\n", "api_server:\n  mcp:\n    allow_real_account: true\n")
	edit(t, dir, "config.yml", "env: test", "env: prod")
	out, _, err := runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--allow-real")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, want := range []string{"daily_max_calls: 10", "daily_max_notional:", "valid_until:", "Environment: prod (REAL MONEY)"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q:\n%s", want, out)
		}
	}
}

func TestSetupNeedsExactPairsAndKnownFlags(t *testing.T) {
	dir := workspace(t)
	for _, args := range [][]string{{}, {"--pairs", "*"}, {"--pairs", "ETH", "--account", "nope"},
		{"--pairs", "ETH", "--key", "tk_00000000"}, {"--pairs", "ETH", "--client", "vim"}, {"--pairs", "ETH", "--apply", "--dry-run"}} {
		if _, _, err := runMCPCommand(t, append([]string{"setup", "--datadir", dir}, args...)...); err == nil {
			t.Errorf("%v must fail", args)
		}
	}
}

func TestSetupRefusesWhenAConfigFileOverrides(t *testing.T) {
	dir := workspace(t)
	extra := filepath.Join(t.TempDir(), "extra.yml")
	if err := os.WriteFile(extra, []byte("api_server: {mcp: {enable: false}}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMCPCommand(t, "setup", "--datadir", dir, "--config", extra, "--pairs", "ETH"); err == nil ||
		!strings.Contains(err.Error(), "overrides") {
		t.Fatalf("override: %v", err)
	}
}

func TestPatchEditsAnExistingSectionAndKeepsComments(t *testing.T) {
	value, err := yamlNode(true)
	if err != nil {
		t.Fatal(err)
	}
	got, err := patchConfig([]byte("# mine\napi_server:\n  port: 9000 # keep\n"),
		[]configChange{{[]string{"api_server", "enable"}, value}})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "# mine\napi_server:\n  port: 9000 # keep\n  enable: true\n" {
		t.Fatalf("patch: %q", got)
	}
	if redactConfigLine("  api_key: ${KEY}") != "  api_key: ${KEY}" || redactConfigLine("u: {user: a, pwd: x}") != "u: {user: a, pwd: <redacted>}" ||
		redactConfigLine("      pwd_hash: '$2a$04$abc'") != "      pwd_hash: <redacted>" {
		t.Fatal("redaction")
	}
}

// A weak administrator password blocks --apply; only a paper robot on loopback may accept it.
func TestSetupBlocksWeakPasswords(t *testing.T) {
	cases := []struct {
		name, env, bind, login string
		allow, applies         bool
	}{
		{name: "template password", env: "dry_run", bind: "127.0.0.1", login: "pwd: '123'"},
		{name: "template accepted", env: "dry_run", bind: "127.0.0.1", login: "pwd: '123'", allow: true, applies: true},
		{name: "short accepted on localhost", env: "dry_run", bind: "localhost", login: "pwd: short", allow: true, applies: true},
		{name: "public bind", env: "dry_run", bind: "0.0.0.0", login: "pwd: '123'", allow: true},
		{name: "testnet", env: "test", bind: "127.0.0.1", login: "pwd: '123'", allow: true},
		{name: "real", env: "prod", bind: "127.0.0.1", login: "pwd: '123'", allow: true},
		{name: "empty", env: "dry_run", bind: "127.0.0.1", login: "pwd: ''"},
		{name: "equals user name", env: "dry_run", bind: "127.0.0.1", login: "pwd_hash: '" + hashOf("ban") + "'"},
		{name: "hashed template", env: "dry_run", bind: "127.0.0.1", login: "pwd_hash: '" + hashOf("123") + "'"},
		{name: "eleven characters", env: "dry_run", bind: "127.0.0.1", login: "pwd: abcdefghijk"},
		{name: "twelve characters", env: "dry_run", bind: "0.0.0.0", login: "pwd: abcdefghijkl", applies: true},
		{name: "strong on testnet", env: "test", bind: "0.0.0.0", login: "pwd: abcdefghijkl", applies: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := workspace(t)
			local := filepath.Join(dir, "config.local.yml")
			raw := read(t, local)
			start := strings.Index(raw, "pwd_hash: '")
			end := start + strings.Index(raw[start:], "\n")
			edit(t, dir, "config.local.yml", raw[start:end], c.login)
			edit(t, dir, "config.yml", "env: dry_run", "env: "+c.env)
			edit(t, dir, "config.yml", "bind_ip: 127.0.0.1", "bind_ip: "+c.bind)
			edit(t, dir, "config.local.yml", "api_server:\n", "api_server:\n  mcp:\n    allow_real_account: true\n")
			before := read(t, local)
			args := []string{"setup", "--datadir", dir, "--pairs", "ETH", "--allow-real", "--apply"}
			if c.allow {
				args = append(args, "--allow-weak-password")
			}
			out, _, err := runMCPCommand(t, args...)
			if c.applies {
				// an account without credentials is still written, and reported by the exit code
				if read(t, local) == before || c.env == "dry_run" && err != nil {
					t.Fatalf("must apply: %v\n%s", err, out)
				}
				return
			}
			if err == nil || read(t, local) != before || !strings.Contains(out, "BLOCKED: the password of user \"ban\"") ||
				!strings.Contains(out, "api_server.users[user=ban].pwd_hash") {
				t.Fatalf("must block: %v\n%s", err, out)
			}
		})
	}
}

// A weak password is an error on a public bind, and when trade is expected of an account that is not paper.
func TestStatusJudgesWeakPasswords(t *testing.T) {
	for _, c := range []struct {
		env, bind, expect, severity string
	}{
		{"dry_run", "127.0.0.1", "", "warning"},
		{"dry_run", "127.0.0.1", "trade", "warning"},
		{"dry_run", "0.0.0.0", "", "error"},
		{"test", "127.0.0.1", "", "warning"},
		{"test", "127.0.0.1", "read", "warning"},
		{"test", "127.0.0.1", "trade", "error"},
		{"prod", "0.0.0.0", "", "error"},
	} {
		dir := workspace(t)
		raw := read(t, filepath.Join(dir, "config.local.yml"))
		start := strings.Index(raw, "pwd_hash: '")
		end := start + strings.Index(raw[start:], "\n")
		edit(t, dir, "config.local.yml", raw[start:end], "pwd: '123'")
		edit(t, dir, "config.yml", "env: dry_run", "env: "+c.env)
		edit(t, dir, "config.yml", "bind_ip: 127.0.0.1", "bind_ip: "+c.bind)
		args := []string{}
		if c.expect != "" {
			args = []string{"--expect", c.expect}
		}
		r, code := report(t, dir, args...)
		var severity string
		for _, p := range r.Problems {
			if strings.HasPrefix(p.Message, "the password of user") {
				severity = p.Severity
			}
		}
		if severity != c.severity || r.Users[0].Weak == "" || c.severity == "error" && c.expect != "" && code != 2 {
			t.Errorf("%+v: severity %q, exit %d", c, severity, code)
		}
	}
}

// Paper approvals are notified too: the report names the channels, and warns while approval links are relative.
func TestStatusReportsNotificationsAndApprovalLinks(t *testing.T) {
	dir := workspace(t)
	if out, _, err := runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--apply"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	relative := func(r *accessReport) bool {
		return slices.ContainsFunc(r.Problems, func(p accessProblem) bool {
			return p.Severity == "warning" && strings.Contains(p.Message, "gateway_link.dashboard_url")
		})
	}
	r, _ := report(t, dir)
	if r.Server.DashboardURL != "" || !relative(r) || r.Accounts[0].Notification.CanReachHuman {
		t.Fatalf("without a channel and an address: %+v %+v", r.Server, r.Accounts[0].Notification)
	}
	extra := filepath.Join(t.TempDir(), "extra.yml")
	if err := os.WriteFile(extra, []byte("api_server: {mcp: {gateway_link: {dashboard_url: 'https://bot.example.com'}}}\n"+
		"rpc_channels:\n  hook: {type: wework, msg_types: [approval_notify]}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, _ = report(t, dir, "--config", extra)
	if r.Server.DashboardURL != "https://bot.example.com" || relative(r) || !r.Accounts[0].Notification.CanReachHuman ||
		!slices.Equal(r.Accounts[0].Notification.Channels, []string{"hook"}) {
		t.Fatalf("with both: %+v %+v", r.Server, r.Accounts[0].Notification)
	}
}
