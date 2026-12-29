package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
)

type connectEnv struct {
	home, project string
	store         *pairing.Store
	srv           *httptest.Server
}

func newConnectEnv(t *testing.T) *connectEnv {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("BANBOT_MCP_HOME", filepath.Join(home, ".banbot", "mcp"))
	t.Setenv("CODEX_HOME", "")
	store, err := pairing.OpenStore(filepath.Join(t.TempDir(), "tokens.json"), pairing.Policy{})
	if err != nil {
		t.Fatal(err)
	}
	reg := mcp.NewRegistry("test", "UTC")
	mcp.Register(reg, "get_kb", "read", mcp.Read, func(context.Context, struct{}, *mcp.Source) (any, error) { return "ok", nil })
	verify := func(secret string) (mcp.Level, bool) {
		tok, err := store.Verify(secret)
		if err != nil {
			return mcp.Read, false
		}
		return mcp.Level(tok.Level), true
	}
	mux := http.NewServeMux()
	mux.Handle("/api/connect/exchange", store.ExchangeHandler())
	mux.Handle("/", reg.LocalHTTPWithTokens(mcp.Operate, "", nil, verify))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &connectEnv{home: home, project: t.TempDir(), store: store, srv: srv}
}

func (e *connectEnv) code(t *testing.T, level pairing.Level) string {
	t.Helper()
	code, err := e.store.NewCode(pairing.Creator{Name: "ui", Human: true, MaxLevel: pairing.LevelOperate},
		pairing.Spec{Level: level, Audience: pairing.AudienceResearch},
		pairing.Connection{ServerName: "banbot-research", URL: e.srv.URL + "/api/mcp"})
	if err != nil {
		t.Fatal(err)
	}
	return code.Value
}

func (e *connectEnv) tokens(t *testing.T) []pairing.View {
	t.Helper()
	views, err := e.store.List()
	if err != nil {
		t.Fatal(err)
	}
	return views
}

func TestConnectPreviewDoesNotConsumeCode(t *testing.T) {
	e := newConnectEnv(t)
	code := e.code(t, pairing.LevelRead)
	out, log, err := runMCPCommand(t, "connect", code, "--client", "claude-code", "--from", e.srv.URL, "--project-dir", e.project)
	if err != nil || !strings.Contains(log, "Preview only") || !strings.Contains(log, "banbot-research") || strings.Contains(out+log, "bbk_") {
		t.Fatalf("preview: out=%q log=%q err=%v", out, log, err)
	}
	if _, err := os.Stat(filepath.Join(e.home, ".claude.json")); err == nil {
		t.Fatal("preview wrote the client config")
	}
	if len(e.tokens(t)) != 0 {
		t.Fatal("preview issued a token")
	}
	// The same code still works.
	if _, log, err = runMCPCommand(t, "connect", code, "--client", "claude-code", "--from", e.srv.URL, "--project-dir", e.project, "--apply"); err != nil {
		t.Fatalf("apply: %v %s", err, log)
	}
}

func TestConnectApplyDoctorRevokeUninstall(t *testing.T) {
	e := newConnectEnv(t)
	cfg := filepath.Join(e.home, ".claude.json")
	original := `{"numStartups": 9007199254740993, "mcpServers": {"hand-written": {"command": "x"}}}`
	if err := os.WriteFile(cfg, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	out, log, err := runMCPCommand(t, "connect", e.code(t, pairing.LevelRead), "--client", "claude-code", "--from", e.srv.URL,
		"--project-dir", e.project, "--yes")
	if err != nil {
		t.Fatalf("connect: %v\n%s", err, log)
	}
	if !strings.Contains(out, "MCP handshake OK") || !strings.Contains(out, "read-only") {
		t.Fatalf("doctor output: %q", out)
	}
	raw, _ := os.ReadFile(cfg)
	var parsed struct {
		NumStartups json.Number               `json:"numStartups"`
		Servers     map[string]map[string]any `json:"mcpServers"`
	}
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	if err := d.Decode(&parsed); err != nil || parsed.NumStartups.String() != "9007199254740993" || parsed.Servers["hand-written"]["command"] != "x" {
		t.Fatalf("existing config damaged: %s", raw)
	}
	entry := parsed.Servers["banbot-research"]
	if entry["url"] != e.srv.URL+"/api/mcp" || entry["type"] != "http" {
		t.Fatalf("entry: %v", entry)
	}
	token := strings.TrimPrefix(entry["headers"].(map[string]any)["Authorization"].(string), "Bearer ")
	if !strings.HasPrefix(token, "bbk_") {
		t.Fatalf("token not written: %v", entry)
	}
	if strings.Contains(out+log, token) {
		t.Fatal("token leaked to command output")
	}
	if runtime.GOOS != "windows" {
		for _, p := range []string{cfg, filepath.Join(e.home, ".banbot", "mcp", "banbot-research.token")} {
			if info, err := os.Stat(p); err != nil || info.Mode().Perm()&0o077 != 0 {
				t.Fatalf("%s not private: %v %v", p, info, err)
			}
		}
		matches, _ := filepath.Glob(filepath.Join(e.home, ".claude.json.banbot-*.bak"))
		if len(matches) != 1 {
			t.Fatalf("backup missing: %v", matches)
		}
	}
	// Re-applying the identical entry is a no-op (no second backup).
	params := []string{"install", "--client", "claude-code", "--role", "research", "--url", e.srv.URL, "--token-file",
		filepath.Join(e.home, ".banbot", "mcp", "banbot-research.token"), "--project-dir", e.project, "--apply"}
	if _, log, err = runMCPCommand(t, params...); err != nil || !strings.Contains(log, "no change needed") {
		t.Fatalf("idempotency: %v %s", err, log)
	}
	// doctor by saved name.
	if out, _, err = runMCPCommand(t, "doctor", "--name", "banbot-research"); err != nil || !strings.Contains(out, "Token valid until") {
		t.Fatalf("doctor --name: %v %s", err, out)
	}
	// Revocation shows up in doctor.
	if err := e.store.Revoke(pairing.Creator{Human: true}, e.tokens(t)[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err = runMCPCommand(t, "doctor", "--name", "banbot-research"); err == nil || !strings.Contains(err.Error(), "rejected the token") {
		t.Fatalf("revoked token: %v", err)
	}
	// Uninstall removes only the managed entry.
	if _, _, err = runMCPCommand(t, "install", "--client", "claude-code", "--role", "research", "--uninstall", "--apply", "--project-dir", e.project); err != nil {
		t.Fatal(err)
	}
	raw, _ = os.ReadFile(cfg)
	if strings.Contains(string(raw), "banbot-research") || !strings.Contains(string(raw), "hand-written") {
		t.Fatalf("uninstall result: %s", raw)
	}
}

func TestConnectRejectsBadCodeAndForeignHost(t *testing.T) {
	e := newConnectEnv(t)
	_, _, err := runMCPCommand(t, "connect", "AAAA-BBBB-CCCC-DDDD", "--client", "claude-code", "--from", e.srv.URL, "--apply")
	if err == nil || !strings.Contains(err.Error(), "invalid, expired or already used") {
		t.Fatalf("bad code: %v", err)
	}
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(pairing.ExchangeResponse{ServerName: "banbot-research", URL: "http://evil.example/api/mcp",
			Auth: pairing.Auth{Type: "bearer", Token: "bbk_x"}, Role: pairing.AudienceResearch, Level: "read", ExpiresAt: time.Now().Add(time.Hour)})
	}))
	defer evil.Close()
	if _, _, err := runMCPCommand(t, "connect", "ABCD-EFGH-JKLM-NPQR", "--client", "generic", "--from", evil.URL); err == nil ||
		!strings.Contains(err.Error(), "different host") {
		t.Fatalf("foreign host: %v", err)
	}
	if _, _, err := runMCPCommand(t, "connect", "ABCD-EFGH-JKLM-NPQR", "--client", "generic", "--from", "http://203.0.113.5:8001"); err == nil ||
		!strings.Contains(err.Error(), "plain http") {
		t.Fatalf("plain http to remote host: %v", err)
	}
}

func TestInstallNewClientsFormats(t *testing.T) {
	e := newConnectEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(tokenFile, []byte("bbk_filetoken\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ client, path, scope, needle string }{
		{"vscode", filepath.Join(e.project, ".vscode", "mcp.json"), "", `"servers"`},
		{"gemini", filepath.Join(e.home, ".gemini", "settings.json"), "", `"httpUrl"`},
		{"windsurf", filepath.Join(e.home, ".codeium", "windsurf", "mcp_config.json"), "", `"serverUrl"`},
		{"cursor", filepath.Join(e.home, ".cursor", "mcp.json"), "", `"url"`},
		{"codex", filepath.Join(e.home, ".codex", "config.toml"), "", "BEGIN BANBOT MCP banbot-live-main"},
	} {
		t.Run(c.client, func(t *testing.T) {
			args := []string{"install", "--client", c.client, "--role", "live", "--name", "main", "--account", "acc1",
				"--url", e.srv.URL + "/prefix", "--project-dir", e.project, "--force"}
			if c.client == "codex" {
				args = append(args, "--token-env", "BANBOT_T")
			} else {
				args = append(args, "--token-file", tokenFile)
			}
			if c.client == "codex" {
				if err := os.MkdirAll(filepath.Dir(c.path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(c.path, []byte("# keep\nmodel = 'm'\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			_, log, err := runMCPCommand(t, args...)
			if err != nil || !strings.Contains(log, "dry run") || strings.Contains(log, "bbk_filetoken") {
				t.Fatalf("preview: %v %q", err, log)
			}
			if c.client != "codex" {
				if _, err := os.Stat(c.path); err == nil {
					t.Fatal("preview wrote a file")
				}
			}
			if _, log, err = runMCPCommand(t, append(args, "--apply")...); err != nil || strings.Contains(log, "bbk_filetoken") {
				t.Fatalf("apply: %v %q", err, log)
			}
			raw, err := os.ReadFile(c.path)
			if err != nil || !strings.Contains(string(raw), c.needle) || !strings.Contains(string(raw), "banbot-live-main") ||
				!strings.Contains(string(raw), "/prefix/api/mcp") {
				t.Fatalf("config: %v\n%s", err, raw)
			}
			if c.client == "codex" {
				if !strings.Contains(string(raw), "# keep") || !strings.Contains(string(raw), "BANBOT_T") {
					t.Fatalf("codex config: %s", raw)
				}
			} else if !strings.Contains(string(raw), "bbk_filetoken") || !strings.Contains(string(raw), "acc1") {
				t.Fatalf("literal token / account missing: %s", raw)
			}
			// Second apply: no change, uninstall: removed, user content kept.
			if _, log, _ = runMCPCommand(t, append(args, "--apply")...); !strings.Contains(log, "no change needed") {
				t.Fatalf("not idempotent: %q", log)
			}
			if _, _, err = runMCPCommand(t, append(args, "--apply", "--uninstall")...); err != nil {
				t.Fatal(err)
			}
			raw, _ = os.ReadFile(c.path)
			if strings.Contains(string(raw), "banbot-live-main") {
				t.Fatalf("uninstall left the entry: %s", raw)
			}
			if c.client == "codex" && !strings.Contains(string(raw), "# keep") {
				t.Fatalf("uninstall damaged codex config: %s", raw)
			}
		})
	}
}

func TestInstallKeepsHandWrittenSameNameEntry(t *testing.T) {
	e := newConnectEnv(t)
	mine := filepath.Join(e.project, ".cursor-mine")
	_ = mine
	path := filepath.Join(e.home, ".cursor", "mcp.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	original := `{"mcpServers":{"banbot-research":{"command":"my-own-script"}}}`
	if err := os.WriteFile(path, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := runMCPCommand(t, "install", "--client", "cursor", "--role", "research", "--token-env", "T", "--apply", "--project-dir", e.project)
	if err == nil || !strings.Contains(err.Error(), "not created by Banbot") {
		t.Fatalf("expected refusal, got %v", err)
	}
	if raw, _ := os.ReadFile(path); string(raw) != original {
		t.Fatalf("hand-written entry modified: %s", raw)
	}
	if _, _, err = runMCPCommand(t, "install", "--client", "cursor", "--role", "research", "--uninstall", "--apply", "--project-dir", e.project); err == nil {
		t.Fatal("uninstall must not delete a hand-written entry")
	}
	if raw, _ := os.ReadFile(path); string(raw) != original {
		t.Fatalf("hand-written entry removed: %s", raw)
	}
}

func TestProjectScopePlaintextTokenNeedsForce(t *testing.T) {
	e := newConnectEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "tok")
	_ = os.WriteFile(tokenFile, []byte("bbk_x"), 0o600)
	_, _, err := runMCPCommand(t, "install", "--client", "claude-code", "--scope", "project", "--role", "research", "--token-file", tokenFile,
		"--project-dir", e.project, "--apply")
	if err == nil || !strings.Contains(err.Error(), "committed to git") {
		t.Fatalf("want refusal, got %v", err)
	}
	if _, _, err = runMCPCommand(t, "install", "--client", "claude-code", "--scope", "project", "--role", "research", "--token-env", "T",
		"--project-dir", e.project, "--apply"); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(filepath.Join(e.project, ".mcp.json"))
	if !strings.Contains(string(raw), "${T}") || strings.Contains(string(raw), "bbk_") {
		t.Fatalf("env reference expected: %s", raw)
	}
}

func TestTokenCommandRefusesLevelRaiseWithoutTerminal(t *testing.T) {
	dir := t.TempDir()
	_, _, err := runMCPCommand(t, "token", "create", "--datadir", dir, "--level", "operate")
	if err == nil || !strings.Contains(err.Error(), "interactive terminal") {
		t.Fatalf("agent-style call must be refused: %v", err)
	}
	out, _, err := runMCPCommand(t, "token", "create", "--datadir", dir, "--level", "read", "--label", "t")
	if err != nil || !strings.HasPrefix(strings.TrimSpace(out), "bbk_") {
		t.Fatalf("read token: %v %q", err, out)
	}
	list, _, err := runMCPCommand(t, "token", "list", "--datadir", dir)
	if err != nil || strings.Contains(list, strings.TrimSpace(out)) || !strings.Contains(list, "active") {
		t.Fatalf("list: %v %q", err, list)
	}
	id := strings.Fields(list)[0]
	if _, _, err = runMCPCommand(t, "token", "revoke", id, "--datadir", dir); err != nil {
		t.Fatal(err)
	}
	if list, _, _ = runMCPCommand(t, "token", "list", "--datadir", dir); !strings.Contains(list, "revoked") {
		t.Fatalf("revoke not visible: %q", list)
	}
}

func TestSkillsInstallLanguages(t *testing.T) {
	front := func(lang, name string) (string, string) {
		t.Helper()
		dir := t.TempDir()
		args := []string{"skills", "install", "--client", "claude-code", "--dir", dir}
		if lang != "" {
			args = append(args, "--lang", lang)
		}
		if _, _, err := runMCPCommand(t, args...); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dir, name, "SKILL.md"))
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(string(data), "\n")
		return lines[1], lines[2]
	}
	for _, name := range kb.ListSkills() {
		enName, enDesc := front("en", name)
		cnName, _ := front("cn", name)
		if enName != "name: "+name || cnName != enName || strings.ContainsFunc(enDesc, func(r rune) bool { return unicode.Is(unicode.Han, r) }) {
			t.Fatalf("%s: en %q %q, cn %q", name, enName, enDesc, cnName)
		}
	}
	if _, _, err := runMCPCommand(t, "skills", "install", "--dir", t.TempDir(), "--lang", "fr"); err == nil {
		t.Fatal("an unsupported language was accepted")
	}
}

func TestSkillsInstallKeepsHandWrittenFolders(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "banbot-research"), 0o755); err != nil {
		t.Fatal(err)
	}
	mine := filepath.Join(dir, "banbot-research", "SKILL.md")
	_ = os.WriteFile(mine, []byte("my own"), 0o644)
	if _, log, err := runMCPCommand(t, "skills", "install", "--client", "claude-code", "--dir", dir); err != nil || !strings.Contains(log, "kept") {
		t.Fatalf("%v %s", err, log)
	}
	if raw, _ := os.ReadFile(mine); string(raw) != "my own" {
		t.Fatal("hand-written skill overwritten")
	}
	if _, _, err := runMCPCommand(t, "skills", "install", "--client", "cursor"); err == nil {
		t.Fatal("unverified client must require --dir")
	}
}

// The pairing prompt tells the Agent to run
// `bot mcp doctor --name <server> --client <client>`; the command must accept
// that exact form, and the client check must fail when the entry is missing.
func TestDoctorAcceptsClientFlagAndChecksClientConfig(t *testing.T) {
	cmd := newMCPDoctorCommand()
	if cmd.Flags().Lookup("client") == nil {
		t.Fatal("doctor must accept --client (the pairing prompt uses it)")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("CODEX_HOME", filepath.Join(home, ".codex"))
	var out bytes.Buffer
	if err := checkClientHasEntry(&out, "codex", "banbot-research"); err == nil {
		t.Fatal("missing client config must fail the check")
	}
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(home, ".codex", "config.toml")
	if err := os.WriteFile(cfg, []byte("[mcp_servers.other]\nurl = \"x\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := checkClientHasEntry(&out, "codex", "banbot-research"); err == nil {
		t.Fatal("config without the entry must fail the check")
	}
	if err := os.WriteFile(cfg, []byte("[mcp_servers.banbot-research]\nurl = \"x\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := checkClientHasEntry(&out, "codex", "banbot-research"); err != nil {
		t.Fatalf("entry present: %v", err)
	}
	if err := checkClientHasEntry(&out, "generic", "banbot-research"); err != nil {
		t.Fatalf("generic has no fixed file: %v", err)
	}
}

func TestConnectSaysWhenTheAddressIsNotTheMCPEndpoint(t *testing.T) {
	e := newConnectEnv(t)
	code := e.code(t, pairing.LevelRead)
	server := func(h http.HandlerFunc) string {
		s := httptest.NewServer(h)
		t.Cleanup(s.Close)
		return s.URL
	}
	ping := func(body string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/ping" {
				_, _ = io.WriteString(w, body)
				return
			}
			http.Error(w, "Cannot "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}
	for name, tc := range map[string]struct {
		base string
		want []string
	}{
		"web UI": {server(ping(`{"status":"dev","mcp":"http://127.0.0.1:9911/api/mcp"}`)),
			[]string{"is the Banbot Web UI", "--from http://127.0.0.1:9911", "still unused"}},
		"web UI with a password": {server(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("WWW-Authenticate", `Basic realm="BanBot WebUI"`)
			w.WriteHeader(http.StatusUnauthorized)
		}), []string{"is the Banbot Web UI", "--from http://127.0.0.1:8001"}},
		"dashboard without MCP": {server(ping(`{"status":"pong"}`)), []string{"api_server.mcp.enable"}},
		"another server":        {server(ping(`<html></html>`)), []string{"not a Banbot MCP address", "wrong port"}},
	} {
		_, _, err := runMCPCommand(t, "connect", code, "--client", "claude-code", "--from", tc.base, "--apply")
		for _, want := range tc.want {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: want %q in %v", name, want, err)
			}
		}
		if err != nil && strings.Contains(err.Error(), "expired") {
			t.Errorf("%s blames the code: %v", name, err)
		}
	}
	// The code was never spent on any of them.
	if _, _, err := runMCPCommand(t, "connect", code, "--client", "claude-code", "--from", e.srv.URL, "--apply", "--no-doctor"); err != nil {
		t.Fatalf("code after the wrong addresses: %v", err)
	}
}
