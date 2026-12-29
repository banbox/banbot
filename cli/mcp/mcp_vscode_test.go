package mcp

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/mcp/pairing"
)

// VS Code has no user-level file here: its default location is inside the project, so it follows the
// rule of every other project-level write.
func TestVSCodeDefaultScopeRefusesPlaintextToken(t *testing.T) {
	e := newConnectEnv(t)
	cfg := filepath.Join(e.project, ".vscode", "mcp.json")
	tokenFile := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(tokenFile, []byte("bbk_filetoken\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"install", "--client", "vscode", "--role", "research", "--token-file", tokenFile, "--project-dir", e.project}
	for _, extra := range [][]string{nil, {"--apply"}} {
		out, log, err := runMCPCommand(t, append(args, extra...)...)
		if err == nil || !strings.Contains(err.Error(), ".vscode/mcp.json") || !strings.Contains(err.Error(), "--token-env") {
			t.Fatalf("want refusal, got %v %s", err, log)
		}
		if strings.Contains(out+log+err.Error(), "bbk_filetoken") {
			t.Fatal("token leaked")
		}
	}
	if _, err := os.Stat(cfg); err == nil {
		t.Fatal("refused install wrote the project file")
	}

	// --force accepts it and says where the token went.
	_, log, err := runMCPCommand(t, append(args, "--force", "--apply")...)
	if err != nil || !strings.Contains(log, cfg) || !strings.Contains(log, "plain text") || !strings.Contains(log, "version control") {
		t.Fatalf("forced: %v %q", err, log)
	}
	if strings.Contains(log, "bbk_filetoken") {
		t.Fatal("token leaked")
	}
	if raw, _ := os.ReadFile(cfg); !strings.Contains(string(raw), "bbk_filetoken") {
		t.Fatalf("forced install did not write the token: %s", raw)
	}
	if info, err := os.Stat(cfg); runtime.GOOS != "windows" && (err != nil || info.Mode().Perm()&0o077 != 0) {
		t.Fatalf("not private: %v %v", info, err)
	}
	// Removing the entry needs no flag.
	if _, log, err = runMCPCommand(t, "install", "--client", "vscode", "--role", "research", "--uninstall", "--apply",
		"--project-dir", e.project); err != nil {
		t.Fatalf("uninstall: %v %s", err, log)
	}
}

func TestVSCodeConnectKeepsCodeWhenRefused(t *testing.T) {
	e := newConnectEnv(t)
	code := e.code(t, pairing.LevelRead)
	cfg := filepath.Join(e.project, ".vscode", "mcp.json")
	args := []string{"connect", code, "--client", "vscode", "--from", e.srv.URL, "--project-dir", e.project, "--no-doctor", "--apply"}
	_, log, err := runMCPCommand(t, args...)
	if err == nil || !strings.Contains(err.Error(), "--token-env") || len(e.tokens(t)) != 0 {
		t.Fatalf("refusal must not spend the code: %v %s (%d tokens)", err, log, len(e.tokens(t)))
	}
	// With an environment reference the same code works and the project file holds no token.
	out, log, err := runMCPCommand(t, append(args, "--token-env", "BANBOT_MCP_TOKEN")...)
	if err != nil || strings.Contains(out+log, "bbk_") || !strings.Contains(log, "BANBOT_MCP_TOKEN") {
		t.Fatalf("token-env: %v %q", err, log)
	}
	raw, _ := os.ReadFile(cfg)
	if !strings.Contains(string(raw), "${env:BANBOT_MCP_TOKEN}") || strings.Contains(string(raw), "bbk_") {
		t.Fatalf("env reference expected: %s", raw)
	}
}

// Auto detection finding VS Code next to other clients configures the others and says what to do for it.
func TestAutoConnectSkipsVSCodePlaintext(t *testing.T) {
	e := newConnectEnv(t)
	t.Setenv("PATH", t.TempDir())
	for _, dir := range []string{filepath.Join(e.home, ".cursor"), filepath.Join(e.project, ".vscode")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	_, log, err := runMCPCommand(t, "connect", e.code(t, pairing.LevelRead), "--from", e.srv.URL, "--project-dir", e.project,
		"--no-doctor", "--apply")
	if err != nil || !strings.Contains(log, "vscode: skipped") || !strings.Contains(log, "--token-env") {
		t.Fatalf("auto: %v %s", err, log)
	}
	if _, err := os.Stat(filepath.Join(e.project, ".vscode", "mcp.json")); err == nil {
		t.Fatal("auto wrote a token into the project")
	}
	if raw, err := os.ReadFile(filepath.Join(e.home, ".cursor", "mcp.json")); err != nil || !strings.Contains(string(raw), "bbk_") {
		t.Fatalf("cursor was not configured: %v %s", err, raw)
	}
}

// generic has no configuration file to write: it refuses before the code is spent unless the token can be
// referenced from the environment.
func TestGenericApplyRefusesBeforeSpendingTheCode(t *testing.T) {
	e := newConnectEnv(t)
	code := e.code(t, pairing.LevelRead)
	args := []string{"connect", code, "--client", "generic", "--from", e.srv.URL, "--no-doctor", "--apply"}
	_, log, err := runMCPCommand(t, args...)
	if err == nil || !strings.Contains(err.Error(), "--token-env") || !strings.Contains(err.Error(), "--client") || len(e.tokens(t)) != 0 {
		t.Fatalf("want refusal that keeps the code: %v %s", err, log)
	}
	out, log, err := runMCPCommand(t, append(args, "--token-env", "BANBOT_MCP_TOKEN")...)
	if err != nil || !strings.Contains(log, "${BANBOT_MCP_TOKEN}") || !strings.Contains(log, "export BANBOT_MCP_TOKEN=") ||
		strings.Contains(out+log, "bbk_") || len(e.tokens(t)) != 1 {
		t.Fatalf("token-env: %v %q", err, log)
	}
}
