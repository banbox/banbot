package live

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/gofiber/fiber/v2"
	"golang.org/x/crypto/bcrypt"
)

type guardFixture struct {
	t   *testing.T
	app *fiber.App
	h   *apiHandlers
	now time.Time
	mu  sync.Mutex
}

func newGuardFixture(t *testing.T, mut func(*config.APIServerConfig)) *guardFixture {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte("right-pass"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	api := &config.APIServerConfig{JWTSecretKey: wp12Secret, Users: []*config.UserConfig{
		{Username: "alice", PasswordHash: string(hash)},
		{Username: "bob", PasswordHash: string(hash)},
	}}
	if mut != nil {
		mut(api)
	}
	deps := testHandlerDeps(t)
	deps.Config = config.NewSnapshot(&config.Config{APIServer: api})
	f := &guardFixture{t: t, now: time.Unix(1_700_000_000, 0)}
	f.h = newAPIHandlers(deps)
	f.h.LoginLimiter().Now = func() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.now }
	f.app = fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	f.h.RegApiPub(f.app.Group("/api"))
	return f
}

func (f *guardFixture) advance(d time.Duration) { f.mu.Lock(); f.now = f.now.Add(d); f.mu.Unlock() }

func (f *guardFixture) login(user, pass, ts string, hdr map[string]string) (int, string, http.Header) {
	f.t.Helper()
	body := map[string]string{"username": user, "password": pass}
	if ts != "" {
		body["turnstile_token"] = ts
	}
	raw, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := f.app.Test(req, -1)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func TestLoginLockoutBackoffAndSuccessReset(t *testing.T) {
	f := newGuardFixture(t, nil)
	for i := 0; i < 5; i++ {
		if code, _, _ := f.login("alice", "bad", "", nil); code != 401 {
			t.Fatalf("attempt %d status %d", i, code)
		}
	}
	// locked: correct password must be refused with 429 + Retry-After
	code, body, hdr := f.login("alice", "right-pass", "", nil)
	if code != 429 || hdr.Get("Retry-After") != "30" || !strings.Contains(body, "30 seconds") {
		t.Fatalf("locked: %d %q %v", code, body, hdr)
	}
	if hdr.Get("Cache-Control") != "no-store" {
		t.Fatal("missing no-store")
	}
	f.advance(31 * time.Second)
	if code, _, _ := f.login("alice", "right-pass", "", nil); code != 200 {
		t.Fatalf("after lock expiry: %d", code)
	}
	// success cleared counters: 4 more failures do not lock
	for i := 0; i < 4; i++ {
		f.login("alice", "bad", "", nil)
	}
	if code, _, _ := f.login("alice", "right-pass", "", nil); code != 200 {
		t.Fatalf("counter not reset: %d", code)
	}
	// second lockout doubles to 60s
	for i := 0; i < 5; i++ {
		f.login("alice", "bad", "", nil)
	}
	f.advance(31 * time.Second)
	for i := 0; i < 5; i++ {
		f.login("bob", "bad", "", nil) // locked ip entry keeps failing? first expire
	}
	_, _, hdr = f.login("alice", "right-pass", "", nil)
	if hdr.Get("Retry-After") == "" {
		t.Fatal("expected still locked with backoff")
	}
}

func TestLoginBackoffDoublesAndCaps(t *testing.T) {
	g := access.NewLoginGuard()
	cfg := config.LoginGuardConfig{MaxFailures: 2, LockSeconds: 30, MaxLockSeconds: 100}
	now := time.Unix(1_700_000_000, 0)
	g.Now = func() time.Time { return now }
	var got []int
	for i := 0; i < 4; i++ {
		g.Fail(cfg, "1.1.1.1", "u")
		got = append(got, g.Fail(cfg, "1.1.1.1", "u"))
		now = now.Add(200 * time.Second)
	}
	want := []int{30, 60, 100, 100}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("locks %v want %v", got, want)
		}
	}
}

func TestLoginUnknownUserSameResponseAndLocks(t *testing.T) {
	f := newGuardFixture(t, nil)
	c1, b1, _ := f.login("alice", "bad", "", nil)
	c2, b2, _ := f.login("ghost", "bad", "", nil)
	if c1 != c2 || b1 != b2 {
		t.Fatalf("distinguishable: %d %q vs %d %q", c1, b1, c2, b2)
	}
	// user dimension: different IPs still lock a (non-existent) username
	f2 := newGuardFixture(t, func(c *config.APIServerConfig) { c.TrustedProxyHeader = "CF-Connecting-IP" })
	for i := 0; i < 5; i++ {
		f2.login("ghost", "bad", "", map[string]string{"CF-Connecting-IP": fmt.Sprintf("203.0.113.%d", i+1)})
	}
	code, _, _ := f2.login("ghost", "bad", "", map[string]string{"CF-Connecting-IP": "203.0.113.99"})
	if code != 429 {
		t.Fatalf("unknown user not locked: %d", code)
	}
}

func TestLoginTrustedProxyHeader(t *testing.T) {
	// header ignored when not configured: all clients share one IP and get locked together
	f := newGuardFixture(t, nil)
	for i := 0; i < 5; i++ {
		f.login(fmt.Sprintf("u%d", i), "bad", "", map[string]string{"X-Forwarded-For": fmt.Sprintf("198.51.100.%d", i)})
	}
	if code, _, _ := f.login("alice", "right-pass", "", map[string]string{"X-Forwarded-For": "198.51.100.200"}); code != 429 {
		t.Fatalf("untrusted header must be ignored, got %d", code)
	}
	// configured: per-client counting, rightmost XFF entry is used
	f = newGuardFixture(t, func(c *config.APIServerConfig) { c.TrustedProxyHeader = "X-Forwarded-For" })
	for i := 0; i < 5; i++ {
		f.login(fmt.Sprintf("u%d", i), "bad", "", map[string]string{"X-Forwarded-For": "6.6.6.6, 198.51.100.7"})
	}
	if code, _, _ := f.login("alice", "right-pass", "", map[string]string{"X-Forwarded-For": "6.6.6.6, 198.51.100.8"}); code != 200 {
		t.Fatalf("other client blocked: %d", code)
	}
	if code, _, _ := f.login("alice", "right-pass", "", map[string]string{"X-Forwarded-For": "1.2.3.4, 198.51.100.7"}); code != 429 {
		t.Fatalf("spoofed leftmost entry bypassed lock: %d", code)
	}
}

func TestLoginGlobalLimit(t *testing.T) {
	f := newGuardFixture(t, func(c *config.APIServerConfig) {
		c.LoginGuard.GlobalPerMin = 3
		c.TrustedProxyHeader = "CF-Connecting-IP"
	})
	for i := 0; i < 3; i++ {
		f.login("alice", "right-pass", "", map[string]string{"CF-Connecting-IP": fmt.Sprintf("9.9.9.%d", i)})
	}
	code, _, hdr := f.login("alice", "right-pass", "", map[string]string{"CF-Connecting-IP": "9.9.9.50"})
	if code != 429 || hdr.Get("Retry-After") == "" {
		t.Fatalf("global limit: %d %v", code, hdr)
	}
	f.advance(61 * time.Second)
	if code, _, _ := f.login("alice", "right-pass", "", nil); code != 200 {
		t.Fatalf("after minute: %d", code)
	}
}

func TestLoginGuardBounded(t *testing.T) {
	g := access.NewLoginGuard()
	cfg := config.LoginGuardConfig{}
	for i := 0; i < access.GuardMaxEntries*3; i++ {
		g.Fail(cfg, fmt.Sprintf("ip-%d", i), fmt.Sprintf("user-%d", i))
	}
	if len(g.Ips) > access.GuardMaxEntries || len(g.Users) > access.GuardMaxEntries {
		t.Fatalf("unbounded: %d %d", len(g.Ips), len(g.Users))
	}
}

func TestLoginGuardConcurrent(t *testing.T) {
	g := access.NewLoginGuard()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				ip := fmt.Sprintf("10.0.0.%d", j%7)
				g.Allow(config.LoginGuardConfig{}, ip, "u")
				g.Fail(config.LoginGuardConfig{}, ip, "u")
				if j%50 == 0 {
					g.Success(ip, "u")
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestStratCallGuard(t *testing.T) {
	f := newGuardFixture(t, func(c *config.APIServerConfig) {
		c.Users = []*config.UserConfig{{Username: "fixture", Password: "fixture-password", AccRoles: map[string]string{"acc": "admin"}}}
	})
	call := func(tok string) (int, http.Header) {
		req := httptest.NewRequest(http.MethodPost, "/api/strat_call", strings.NewReader(`{"token":"`+tok+`"}`))
		resp, err := f.app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return resp.StatusCode, resp.Header
	}
	for i := 0; i < 5; i++ {
		if code, _ := call("nope"); code != 401 {
			t.Fatalf("status %d", code)
		}
	}
	code, hdr := call("fixture-password")
	if code != 429 || hdr.Get("Retry-After") == "" {
		t.Fatalf("locked strat_call: %d %v", code, hdr)
	}
}

type fakeDoer struct {
	mu    sync.Mutex
	calls int
	form  string
	fn    func(n int) (*http.Response, error)
}

func (d *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	b, _ := io.ReadAll(req.Body)
	d.mu.Lock()
	d.calls++
	n := d.calls
	d.form = string(b)
	d.mu.Unlock()
	return d.fn(n)
}

func jsonResp(code int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func withTurnstile(t *testing.T, d access.HttpDoer) {
	old := access.TurnstileHTTP
	access.TurnstileHTTP = d
	t.Cleanup(func() { access.TurnstileHTTP = old })
}

func turnstileFixture(t *testing.T) *guardFixture {
	return newGuardFixture(t, func(c *config.APIServerConfig) {
		c.Turnstile = config.TurnstileConfig{Enable: true, SiteKey: "1x00000000000000000000AA", SecretKey: "1x0000000000000000000000000000000AA"}
	})
}

func TestTurnstileLogin(t *testing.T) {
	f := turnstileFixture(t)
	d := &fakeDoer{fn: func(int) (*http.Response, error) { return jsonResp(200, `{"success":true}`) }}
	withTurnstile(t, d)

	code, body, _ := f.login("alice", "right-pass", "", nil)
	if code != 403 || !strings.Contains(body, "captcha_required") || d.calls != 0 {
		t.Fatalf("missing token: %d %q", code, body)
	}
	if code, _, _ := f.login("alice", "right-pass", "tok", nil); code != 200 {
		t.Fatalf("pass: %d", code)
	}
	if !strings.Contains(d.form, "secret=1x0000000000000000000000000000000AA") || !strings.Contains(d.form, "response=tok") || !strings.Contains(d.form, "remoteip=") {
		t.Fatalf("form %q", d.form)
	}

	// failed captcha: 403, not counted as a password failure
	d.fn = func(int) (*http.Response, error) {
		return jsonResp(200, `{"success":false,"error-codes":["invalid-input-response"]}`)
	}
	for i := 0; i < 8; i++ {
		if code, body, _ := f.login("alice", "right-pass", "bad", nil); code != 403 || !strings.Contains(body, "captcha_failed") {
			t.Fatalf("failed: %d %q", code, body)
		}
	}
	d.fn = func(int) (*http.Response, error) { return jsonResp(200, `{"success":true}`) }
	if code, _, _ := f.login("alice", "right-pass", "tok", nil); code != 200 {
		t.Fatalf("captcha failures must not lock: %d", code)
	}

	// network error: fail closed with retries, 503
	d.calls = 0
	d.fn = func(int) (*http.Response, error) { return nil, errors.New("dial timeout") }
	code, body, _ = f.login("alice", "right-pass", "tok", nil)
	if code != 503 || !strings.Contains(body, "captcha_unavailable") || d.calls != access.TurnstileAttempts {
		t.Fatalf("network: %d %q calls=%d", code, body, d.calls)
	}
	// 5xx then success on retry is accepted
	d.calls = 0
	d.fn = func(n int) (*http.Response, error) {
		if n == 1 {
			return jsonResp(502, "bad gateway")
		}
		return jsonResp(200, `{"success":true}`)
	}
	if code, _, _ := f.login("alice", "right-pass", "tok", nil); code != 200 {
		t.Fatalf("retry: %d", code)
	}
	// garbage body fails closed
	d.fn = func(int) (*http.Response, error) { return jsonResp(200, `<html>`) }
	if code, _, _ := f.login("alice", "right-pass", "tok", nil); code != 503 {
		t.Fatalf("garbage: %d", code)
	}
	// bad secret is a server-side problem
	d.fn = func(int) (*http.Response, error) {
		return jsonResp(200, `{"success":false,"error-codes":["invalid-input-secret"]}`)
	}
	if code, _, _ := f.login("alice", "right-pass", "tok", nil); code != 503 {
		t.Fatalf("invalid secret: %d", code)
	}
}

func TestTurnstileCountsTowardGlobalLimit(t *testing.T) {
	f := newGuardFixture(t, func(c *config.APIServerConfig) {
		c.Turnstile = config.TurnstileConfig{Enable: true, SiteKey: "k", SecretKey: "s"}
		c.LoginGuard.GlobalPerMin = 2
	})
	withTurnstile(t, &fakeDoer{fn: func(int) (*http.Response, error) { return jsonResp(200, `{"success":false}`) }})
	f.login("alice", "x", "t", nil)
	f.login("alice", "x", "t", nil)
	if code, _, _ := f.login("alice", "x", "t", nil); code != 429 {
		t.Fatalf("got %d", code)
	}
}

func TestAuthOptions(t *testing.T) {
	get := func(f *guardFixture) (map[string]map[string]any, http.Header) {
		// the legacy "captcha" string field is skipped here; see TestAuthOptionsCaptchaModes
		resp, err := f.app.Test(httptest.NewRequest(http.MethodGet, "/api/auth_options", nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]map[string]any
		raw, _ := io.ReadAll(resp.Body)
		var all map[string]json.RawMessage
		if err := json.Unmarshal(raw, &all); err != nil {
			t.Fatal(err, string(raw))
		}
		delete(all, "captcha")
		raw, _ = json.Marshal(all)
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatal(err, string(raw))
		}
		if strings.Contains(string(raw), "secret") {
			t.Fatal("secret leaked")
		}
		return out, resp.Header
	}
	out, hdr := get(newGuardFixture(t, nil))
	if out["turnstile"]["enabled"] != false || out["turnstile"]["site_key"] != "" || hdr.Get("Cache-Control") != "no-store" {
		t.Fatalf("disabled: %v", out)
	}
	out, _ = get(turnstileFixture(t))
	if out["turnstile"]["enabled"] != true || out["turnstile"]["site_key"] != "1x00000000000000000000AA" {
		t.Fatalf("enabled: %v", out)
	}
}

func TestAuthMiddlewareRejectsNoneAndWrongMethod(t *testing.T) {
	f := newGuardFixture(t, nil)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	app.Get("/x", f.h.AuthMiddleware(wp12Secret), func(c *fiber.Ctx) error { return c.SendString("ok") })
	for name, tok := range map[string]string{
		"none":    "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJ1c2VyIjoiYWxpY2UifQ.",
		"expired": wp12Token(t, "alice", time.Now().Add(-time.Hour)),
	} {
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.Header.Set("X-Authorization", "Bearer "+tok)
		resp, _ := app.Test(req, -1)
		if resp.StatusCode != 401 {
			t.Fatalf("%s: %d", name, resp.StatusCode)
		}
	}
}
