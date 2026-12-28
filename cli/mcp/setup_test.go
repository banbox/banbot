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
		"bot mcp connect <code> --client claude-code --from http://127.0.0.1:8001 --apply", "pwd: <redacted>"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "'123'") {
		t.Error("the preview printed a password")
	}

	if out, _, err = runMCPCommand(t, "setup", "--datadir", dir, "--pairs", "ETH", "--apply"); err != nil {
		t.Fatalf("apply: %v\n%s", err, out)
	}
	written := read(t, local)
	if !strings.HasPrefix(written, original) {
		t.Error("the patch must keep the original text")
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
	edit(t, dir, "config.local.yml", "pairs: [ETH]", "pairs: [ETH]\napi_server:\n  mcp:\n    allow_real_account: true")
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
	if redactConfigLine("  api_key: ${KEY}") != "  api_key: ${KEY}" || redactConfigLine("u: {user: a, pwd: x}") != "u: {user: a, pwd: <redacted>}" {
		t.Fatal("redaction")
	}
}
