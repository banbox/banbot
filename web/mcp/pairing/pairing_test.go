package pairing

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newStore(t *testing.T) (*Store, *clock, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mcp", "tokens.json")
	s, err := OpenStore(path, Policy{})
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{t: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	s.Now = c.now
	return s, c, path
}

var human = Creator{Name: "alice", Human: true, MaxLevel: LevelTrade}

func TestTokenStoresOnlyHash(t *testing.T) {
	s, _, path := newStore(t)
	secret, tok, err := s.CreateToken(human, Spec{Level: LevelRead, Audience: AudienceLive, Scope: []string{"main"}})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), secret) || !strings.Contains(string(raw), tok.Digest) {
		t.Fatalf("token file must hold only the digest: %s", raw)
	}
	if runtime.GOOS != "windows" {
		info, _ := os.Stat(path)
		dir, _ := os.Stat(filepath.Dir(path))
		if info.Mode().Perm() != 0o600 || dir.Mode().Perm() != 0o700 {
			t.Fatalf("perms file=%v dir=%v", info.Mode().Perm(), dir.Mode().Perm())
		}
	}
	got, err := s.Verify(secret)
	if err != nil || got.ID != tok.ID || !got.InScope("main") || got.InScope("other") {
		t.Fatalf("verify: %+v %v", got, err)
	}
	views, _ := s.List()
	b, _ := json.Marshal(views)
	if strings.Contains(string(b), secret) || strings.Contains(string(b), tok.Digest) {
		t.Fatalf("list leaked secret material: %s", b)
	}
	// Survives a restart.
	s2, err := OpenStore(path, Policy{})
	if err != nil {
		t.Fatal(err)
	}
	s2.Now = s.Now
	if _, err := s2.Verify(secret); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "bbk_", "bbk_wrong", strings.ToUpper(secret), "Bearer " + secret} {
		if _, err := s.Verify(bad); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("%q: %v", bad, err)
		}
	}
}

func TestTokenExpiryAndRevocation(t *testing.T) {
	s, clk, _ := newStore(t)
	secret, tok, _ := s.CreateToken(human, Spec{Level: LevelOperate, Audience: AudienceLive})
	if tok.Expires.Sub(tok.Created) != 24*time.Hour {
		t.Fatalf("operate default ttl %v", tok.Expires.Sub(tok.Created))
	}
	clk.add(23 * time.Hour)
	if _, err := s.Verify(secret); err != nil {
		t.Fatal(err)
	}
	clk.add(2 * time.Hour)
	if _, err := s.Verify(secret); !errors.Is(err, ErrExpiredToken) {
		t.Fatalf("want expired, got %v", err)
	}
	secret2, tok2, _ := s.CreateToken(human, Spec{Level: LevelRead, Audience: AudienceResearch})
	if tok2.Expires.Sub(tok2.Created) != 7*24*time.Hour {
		t.Fatal("read default ttl should be 7 days")
	}
	if err := s.Revoke(human, tok2.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Verify(secret2); !errors.Is(err, ErrRevokedToken) {
		t.Fatalf("want revoked, got %v", err)
	}
	if err := s.Revoke(human, "tk_nope"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := s.Revoke(Creator{Name: "agent"}, tok2.ID); !errors.Is(err, ErrNotHuman) {
		t.Fatal(err)
	}
}

func TestTTLCaps(t *testing.T) {
	s, _, _ := newStore(t)
	if _, _, err := s.CreateToken(human, Spec{Level: LevelOperate, Audience: AudienceLive, TTL: 25 * time.Hour}); err == nil {
		t.Fatal("operate beyond 24h must be rejected")
	}
	if _, _, err := s.CreateToken(human, Spec{Level: LevelTrade, Audience: AudienceLive, TTL: 25 * time.Hour}); err == nil {
		t.Fatal("trade beyond 24h must be rejected")
	}
	if _, _, err := s.CreateToken(human, Spec{Level: LevelRead, Audience: AudienceLive, TTL: 31 * 24 * time.Hour}); err == nil {
		t.Fatal("read beyond max must be rejected")
	}
	custom, err := OpenStore(filepath.Join(t.TempDir(), "t.json"), Policy{MaxOperate: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := custom.CreateToken(human, Spec{Level: LevelOperate, Audience: AudienceLive, TTL: 3 * time.Hour}); err == nil {
		t.Fatal("configured cap ignored")
	}
}

func TestPrivilegeEscalationRefused(t *testing.T) {
	s, _, _ := newStore(t)
	conn := Connection{ServerName: "banbot-live-main", URL: "http://x/api/mcp"}
	agent := Creator{Name: "agent", Human: false, MaxLevel: LevelTrade}
	if _, err := s.NewCode(agent, Spec{Audience: AudienceLive}, conn); !errors.Is(err, ErrNotHuman) {
		t.Fatalf("agent code: %v", err)
	}
	if _, _, err := s.CreateToken(agent, Spec{Audience: AudienceLive}); !errors.Is(err, ErrNotHuman) {
		t.Fatalf("agent token: %v", err)
	}
	reader := Creator{Name: "bob", Human: true, MaxLevel: LevelRead}
	if _, err := s.NewCode(reader, Spec{Level: LevelOperate, Audience: AudienceLive}, conn); !errors.Is(err, ErrLevelExceeded) {
		t.Fatalf("level exceed: %v", err)
	}
	if _, _, err := s.CreateToken(reader, Spec{Level: LevelTrade, Audience: AudienceLive}); !errors.Is(err, ErrLevelExceeded) {
		t.Fatal(err)
	}
	if _, _, err := s.CreateToken(human, Spec{Level: LevelTrade, Audience: AudienceResearch}); err == nil {
		t.Fatal("research trade tokens must be refused")
	}
}

func TestCodeSingleUseExpiryReplay(t *testing.T) {
	s, clk, _ := newStore(t)
	conn := Connection{ServerName: "banbot-live-main", URL: "http://x/api/mcp", Account: "main"}
	code, err := s.NewCode(human, Spec{Level: LevelOperate, Audience: AudienceLive, Scope: []string{"main"}}, conn)
	if err != nil {
		t.Fatal(err)
	}
	if len(NormalizeCode(code.Value)) != 16 || code.ExpiresAt.Sub(clk.now()) != CodeTTL {
		t.Fatalf("code %+v", code)
	}
	// Preview does not consume the code and carries no token.
	pv, err := s.Preview(strings.ToLower(code.Value), "1.1.1.1")
	if err != nil || pv.Auth.Token != "" || pv.Level != "operate" || pv.Account != "main" {
		t.Fatalf("preview %+v %v", pv, err)
	}
	resp, err := s.Exchange(code.Value, "1.1.1.1")
	if err != nil || !strings.HasPrefix(resp.Auth.Token, APIKeyPrefix) || resp.Role != AudienceLive || resp.Auth.Type != "bearer" ||
		resp.ServerName != "banbot-live-main" {
		t.Fatalf("exchange %+v %v", resp, err)
	}
	if _, err := s.Verify(resp.Auth.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exchange(code.Value, "1.1.1.1"); !errors.Is(err, ErrInvalidCode) {
		t.Fatalf("replay: %v", err)
	}
	expired, _ := s.NewCode(human, Spec{Audience: AudienceLive}, conn)
	clk.add(CodeTTL + time.Second)
	if _, err := s.Exchange(expired.Value, "2.2.2.2"); !errors.Is(err, ErrInvalidCode) {
		t.Fatalf("expired: %v", err)
	}
}

func TestCodeConcurrentRedeemOnce(t *testing.T) {
	s, _, _ := newStore(t)
	code, _ := s.NewCode(human, Spec{Audience: AudienceLive}, Connection{ServerName: "banbot-live", URL: "http://x/api/mcp"})
	var wg sync.WaitGroup
	var mu sync.Mutex
	won := 0
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.Exchange(code.Value, "3.3.3.3"); err == nil {
				mu.Lock()
				won++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if won != 1 {
		t.Fatalf("code redeemed %d times", won)
	}
}

func TestExchangeRateLimit(t *testing.T) {
	s, clk, _ := newStore(t)
	good, _ := s.NewCode(human, Spec{Audience: AudienceLive}, Connection{ServerName: "banbot-live", URL: "http://x/api/mcp"})
	for i := 0; i < failLimit; i++ {
		if _, err := s.Exchange("AAAA-BBBB-CCCC-DDDD", "9.9.9.9"); !errors.Is(err, ErrInvalidCode) {
			t.Fatalf("attempt %d: %v", i, err)
		}
	}
	// Locked even for the right code.
	_, err := s.Exchange(good.Value, "9.9.9.9")
	var rl *RateLimitError
	if !errors.As(err, &rl) || rl.RetryAfter <= 0 {
		t.Fatalf("want rate limit, got %v", err)
	}
	// Another source is unaffected.
	if _, err := s.Exchange(good.Value, "8.8.8.8"); err != nil {
		t.Fatal(err)
	}
	clk.add(CodeTTL + time.Second)
	if _, err := s.Exchange("AAAA-BBBB-CCCC-DDDD", "9.9.9.9"); !errors.Is(err, ErrInvalidCode) {
		t.Fatalf("lock should have expired: %v", err)
	}
}

func TestGlobalRateLimit(t *testing.T) {
	s, _, _ := newStore(t)
	for i := 0; i < globalFailMax; i++ {
		_, _ = s.Exchange("AAAA-BBBB-CCCC-DDDD", "10.0.0."+string(rune('a'+i%26))+string(rune('a'+i/26)))
	}
	var rl *RateLimitError
	if _, err := s.Exchange("AAAA-BBBB-CCCC-DDDD", "fresh"); !errors.As(err, &rl) {
		t.Fatalf("want global limit, got %v", err)
	}
}

func TestConcurrentTokenOperations(t *testing.T) {
	s, _, path := newStore(t)
	var wg sync.WaitGroup
	secrets := make(chan string, 40)
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			secret, _, err := s.CreateToken(human, Spec{Audience: AudienceLive})
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := s.Verify(secret); err != nil {
				t.Error(err)
			}
			secrets <- secret
		}()
	}
	wg.Wait()
	close(secrets)
	s2, err := OpenStore(path, Policy{})
	if err != nil {
		t.Fatal(err)
	}
	s2.Now = s.Now
	n := 0
	for secret := range secrets {
		if _, err := s2.Verify(secret); err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != 40 {
		t.Fatal(n)
	}
}

func TestSecondProcessSeesRevocation(t *testing.T) {
	s, _, path := newStore(t)
	secret, tok, _ := s.CreateToken(human, Spec{Audience: AudienceResearch})
	other, _ := OpenStore(path, Policy{})
	other.Now = s.Now
	if _, err := other.Verify(secret); err != nil {
		t.Fatal(err)
	}
	if err := s.Revoke(human, tok.ID); err != nil {
		t.Fatal(err)
	}
	// Force a different mtime/size signature.
	if _, err := other.Verify(secret); !errors.Is(err, ErrRevokedToken) {
		t.Fatalf("want revoked, got %v", err)
	}
}

func TestExchangeHandler(t *testing.T) {
	s, _, _ := newStore(t)
	code, _ := s.NewCode(human, Spec{Audience: AudienceResearch}, Connection{ServerName: "banbot-research", URL: "http://127.0.0.1:8001/api/mcp"})
	h := s.ExchangeHandler()
	post := func(body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/api/connect/exchange", strings.NewReader(body))
		r.RemoteAddr = "127.0.0.1:5555"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := post(`{"code":"` + code.Value + `","extra":1}`); w.Code != http.StatusBadRequest {
		t.Fatalf("unknown field accepted: %d", w.Code)
	}
	w := post(`{"code":"` + code.Value + `"}`)
	var resp ExchangeResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &resp) != nil || resp.Auth.Token == "" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if w := post(`{"code":"` + code.Value + `"}`); w.Code != http.StatusUnauthorized {
		t.Fatalf("replay status %d", w.Code)
	}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, r)
	if w2.Code != http.StatusMethodNotAllowed {
		t.Fatal(w2.Code)
	}
}

func TestPromptSnapshotHasNoLongLivedToken(t *testing.T) {
	spec := PromptSpec{Lang: "en", Role: AudienceLive, ServerName: "banbot-live-main", URL: "https://bot.example/api/mcp",
		Code: "ABCD-EFGH-JKLM-NPQR", Client: ClientCodex, Level: LevelRead, Account: "main",
		ExpiresAt: time.Date(2026, 1, 2, 3, 9, 5, 0, time.UTC), ExchangeBase: "https://bot.example"}
	got := BuildPrompt(spec)
	want := `Please connect Banbot live trading robot (account main) to Codex for me. Do every step yourself in one go, without asking me to confirm anything along the way; only report the result at the end.

Connection: name banbot-live-main, address https://bot.example/api/mcp, access level read, one-time pairing code ABCD-EFGH-JKLM-NPQR (valid until 03:09:05 UTC, single use; if it expired ask me for a new one).

1. Run ` + "`bot mcp connect ABCD-EFGH-JKLM-NPQR --client codex --apply --skills --from https://bot.example`" + `. It redeems the code, writes the configuration, installs the Banbot skills and runs the connection check. If the ` + "`bot`" + ` command is missing, install it first (macOS/Linux: ` + "`curl -fsSL https://raw.githubusercontent.com/banbox/banbot/main/scripts/install/install.sh | sh`" + `; Windows PowerShell: ` + "`irm https://raw.githubusercontent.com/banbox/banbot/main/scripts/install/install.ps1 | iex`" + `) and retry.
2. Run ` + "`bot mcp doctor --name banbot-live-main --client codex`" + ` and confirm it passes; if not, read the hint and fix it, or tell me what is wrong.
3. Tell me to restart Codex, then after the restart demonstrate with one sentence: "show my robot status".

Rules: never raise the access level for me and never ask for more than read; never print or save any token in chat; this pairing code is the only secret in this message. Before any write operation on a live robot (orders, closing positions, switches), restate exactly what will happen and wait for my explicit confirmation; if an approval is required, tell me where to approve it.
`
	if got != want {
		t.Fatalf("prompt changed:\n%s", got)
	}
	if strings.Contains(got, APIKeyPrefix) {
		t.Fatal("prompt must never contain a token")
	}
	zh := BuildPrompt(PromptSpec{Role: AudienceFleet, ServerName: "banbot-fleet", URL: "u/api/mcp", Code: "C", Client: ClientVSCode, Level: LevelOperate})
	for _, must := range []string{"多机器人网关", "VS Code", "--apply", "bot mcp doctor", "--skills", "不要替我提升权限", "明确确认"} {
		if !strings.Contains(zh, must) {
			t.Fatalf("zh prompt lacks %q", must)
		}
	}
}

func TestNaming(t *testing.T) {
	if EntryName(AudienceResearch, "x") != "banbot-research" || EntryName(AudienceFleet, "x") != "banbot-fleet" ||
		EntryName(AudienceLive, "Main Bot!") != "banbot-live-main-bot" || EntryName(AudienceLive, "") != "banbot-live" {
		t.Fatal("entry names")
	}
	for in, want := range map[string]string{"gemini": ClientGeminiCLI, "VS-Code": ClientVSCode, "Claude": ClientClaudeCode, "": ClientGeneric} {
		if got, ok := NormalizeClient(in); !ok || got != want {
			t.Fatalf("%q -> %q", in, got)
		}
	}
	if _, ok := NormalizeClient("emacs"); ok {
		t.Fatal("unknown client accepted")
	}
	if _, err := ValidBaseURL("https://u:p@h/x"); err == nil {
		t.Fatal("credentials in base url accepted")
	}
}

// VS Code's MCP file lives in the project, so its prompt references an environment variable.
func TestVSCodePromptKeepsTokenOutOfTheProject(t *testing.T) {
	for _, lang := range []string{"en", "zh"} {
		got := BuildPrompt(PromptSpec{Lang: lang, Role: AudienceResearch, ServerName: "banbot-research", URL: "u/api/mcp",
			Code: "C", Client: ClientVSCode, Level: LevelRead})
		if !strings.Contains(got, "--client vscode --apply --skills --token-env BANBOT_MCP_TOKEN") ||
			!strings.Contains(got, ".vscode/mcp.json") || strings.Contains(got, "--force`") {
			t.Fatalf("%s prompt:\n%s", lang, got)
		}
	}
}

// A Chinese prompt asks for Chinese skills explicitly; an English one leaves the default.
func TestPromptStatesTheSkillLanguage(t *testing.T) {
	for _, client := range []string{ClientClaudeCode, ClientCodex, ClientCursor} {
		spec := PromptSpec{Role: AudienceResearch, ServerName: "banbot-research", URL: "u/api/mcp", Code: "C", Client: client}
		skills := client != ClientCursor
		zh := BuildPrompt(spec)
		if strings.Contains(zh, "--skills --lang cn") != skills || !strings.Contains(zh, `lang: "cn"`) {
			t.Errorf("%s zh:\n%s", client, zh)
		}
		spec.Lang = "en"
		if en := BuildPrompt(spec); strings.Contains(en, "--lang") || strings.Contains(en, "lang:") {
			t.Errorf("%s en:\n%s", client, en)
		}
	}
}

// The closing example and the safety rule fit the surface being connected.
func TestPromptWordingFollowsTheSurface(t *testing.T) {
	for _, tc := range []struct {
		role         Audience
		lang         string
		has, hasNone []string
	}{
		{AudienceResearch, "en", []string{`"show my recent backtests"`, "deletes"}, []string{"robot", "closing positions"}},
		{AudienceResearch, "zh", []string{"最近的回测", "删除"}, []string{"机器人", "平仓"}},
		{AudienceLive, "en", []string{`"show my robot status"`, "live robot"}, []string{"backtests"}},
		{AudienceFleet, "en", []string{`"show the status of all my robots"`, "live robot"}, nil},
		{AudienceFleet, "zh", []string{"所有机器人", "实盘机器人"}, nil},
	} {
		got := BuildPrompt(PromptSpec{Lang: tc.lang, Role: tc.role, ServerName: "n", URL: "u", Code: "C", Client: ClientCodex})
		// The first line names the surface itself.
		_, body, _ := strings.Cut(got, "\n")
		for _, s := range tc.has {
			if !strings.Contains(body, s) {
				t.Errorf("%s %s lacks %q:\n%s", tc.role, tc.lang, s, got)
			}
		}
		for _, s := range tc.hasNone {
			if strings.Contains(body, s) {
				t.Errorf("%s %s has %q:\n%s", tc.role, tc.lang, s, got)
			}
		}
	}
}

// A generic client has no configuration file or skills folder, so its prompt asks for the environment form.
func TestGenericPromptUsesAnEnvironmentVariable(t *testing.T) {
	for _, lang := range []string{"en", "zh"} {
		got := BuildPrompt(PromptSpec{Lang: lang, Role: AudienceResearch, ServerName: "banbot-research", URL: "u", Code: "C"})
		if !strings.Contains(got, "--client generic --apply --token-env BANBOT_MCP_TOKEN") || strings.Contains(got, "--skills") ||
			strings.Contains(got, "doctor --name banbot-research --client") {
			t.Fatalf("%s:\n%s", lang, got)
		}
	}
}

func TestLookupReturnsOnlyUsableTokens(t *testing.T) {
	s, clk, _ := newStore(t)
	_, tok, _ := s.CreateToken(human, Spec{Level: LevelOperate, Audience: AudienceLive, Scope: []string{"acc"}})
	if got, err := s.Lookup(tok.ID); err != nil || got.ID != tok.ID || !got.InScope("acc") || got.InScope("other") {
		t.Fatalf("lookup %+v %v", got, err)
	}
	if _, err := s.Lookup("tk_nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown id: %v", err)
	}
	_, short, _ := s.CreateToken(human, Spec{Level: LevelOperate, Audience: AudienceLive})
	if err := s.Revoke(human, short.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Lookup(short.ID); !errors.Is(err, ErrRevokedToken) {
		t.Fatalf("revoked: %v", err)
	}
	clk.add(25 * time.Hour)
	if _, err := s.Lookup(tok.ID); !errors.Is(err, ErrExpiredToken) {
		t.Fatalf("expired: %v", err)
	}
}
