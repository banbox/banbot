package live

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/live/access"
)

const (
	powVecJWT       = "banbot-test-jwt-secret-key-0123456789"
	powVecSecret    = "1d1447e9f6b4eb5eb5d1f3c25dc9f48c4742e3402bf88a22e438f9b67e0596e5"
	powVecSalt      = "00112233445566778899aabbccddeeff?expires=1700000120&"
	powVecNumber    = 4242
	powVecChallenge = "5e035d9281a60c5fa1efbdedf4a530794857b9ebc4c33666331db17d7ff61258"
	powVecSignature = "68ed5d54c47e078ff38660aa9ce0257c5dcb5ed3655bff4fee34ffda256c83a8"
	powVecToken     = "eyJhbGdvcml0aG0iOiJTSEEtMjU2IiwiY2hhbGxlbmdlIjoiNWUwMzVkOTI4MWE2MGM1ZmExZWZiZGVkZjRhNTMwNzk0ODU3YjllYmM0YzMzNjY2MzMxZGIxN2Q3ZmY2MTI1OCIsIm51bWJlciI6NDI0Miwic2FsdCI6IjAwMTEyMjMzNDQ1NTY2Nzc4ODk5YWFiYmNjZGRlZWZmP2V4cGlyZXM9MTcwMDAwMDEyMCYiLCJzaWduYXR1cmUiOiI2OGVkNWQ1NGM0N2UwNzhmZjM4NjYwYWE5Y2UwMjU3YzVkY2I1ZWQzNjU1YmZmNGZlZTM0ZmZkYTI1NmM4M2E4In0="
)

func TestPowVectors(t *testing.T) {
	secret := access.PowSecret(powVecJWT)
	if hex.EncodeToString(secret) != powVecSecret {
		t.Fatalf("secret %x", secret)
	}
	if got := access.PowHash(powVecSalt, powVecNumber); got != powVecChallenge {
		t.Fatalf("challenge %s", got)
	}
	if got := access.PowSign(secret, powVecChallenge); got != powVecSignature {
		t.Fatalf("signature %s", got)
	}
	r := access.PowNewChallenge(secret, "00112233445566778899aabbccddeeff", time.Unix(1700000120, 0), powVecNumber, 10000)
	if r.Salt != powVecSalt || r.Challenge != powVecChallenge || r.Signature != powVecSignature {
		t.Fatalf("challenge %+v", r)
	}
	if _, _, err := access.VerifyPowToken(secret, powVecToken, time.Unix(1700000000, 0)); err != nil {
		t.Fatalf("vector token: %v", err)
	}
	// the same token with Go's own JSON escaping (&) is equivalent
	esc := base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(mustB64(t, powVecToken), "&", `&`)))
	if _, _, err := access.VerifyPowToken(secret, esc, time.Unix(1700000000, 0)); err != nil {
		t.Fatalf("escaped token: %v", err)
	}
}

func mustB64(t *testing.T, s string) string {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func powSolve(t *testing.T, ch access.PowChallengeResp) int64 {
	t.Helper()
	for n := int64(0); n <= int64(ch.MaxNumber); n++ {
		if access.PowHash(ch.Salt, n) == ch.Challenge {
			return n
		}
	}
	t.Fatalf("unsolvable challenge %+v", ch)
	return 0
}

func powMakeToken(ch access.PowChallengeResp, number int64) string {
	raw, _ := json.Marshal(access.PowToken{Algorithm: ch.Algorithm, Challenge: ch.Challenge, Number: number, Salt: ch.Salt, Signature: ch.Signature})
	return base64.StdEncoding.EncodeToString(raw)
}

func powFixture(t *testing.T, mut func(*config.APIServerConfig)) *guardFixture {
	f := newGuardFixture(t, func(c *config.APIServerConfig) {
		c.PowCaptcha = config.PowCaptchaConfig{Enable: true, MaxNumber: 2000}
		if mut != nil {
			mut(c)
		}
	})
	f.h.PowState().Now = func() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.now }
	return f
}

func (f *guardFixture) challenge(hdr map[string]string) (int, access.PowChallengeResp, http.Header, string) {
	f.t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/captcha_challenge", nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := f.app.Test(req, -1)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var ch access.PowChallengeResp
	if resp.StatusCode == 200 {
		if err := json.Unmarshal(raw, &ch); err != nil {
			f.t.Fatal(err, string(raw))
		}
	}
	return resp.StatusCode, ch, resp.Header, string(raw)
}

func (f *guardFixture) loginPow(user, pass, pow string) (int, string) {
	f.t.Helper()
	raw, _ := json.Marshal(map[string]string{"username": user, "password": pass, "pow_token": pow})
	req := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.app.Test(req, -1)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (f *guardFixture) solved(t *testing.T) string {
	code, ch, _, body := f.challenge(nil)
	if code != 200 {
		t.Fatalf("challenge: %d %s", code, body)
	}
	return powMakeToken(ch, powSolve(t, ch))
}

func TestPowChallengeIssueSolveVerify(t *testing.T) {
	f := powFixture(t, nil)
	code, ch, hdr, body := f.challenge(nil)
	if code != 200 || hdr.Get("Cache-Control") != "no-store" || ch.Algorithm != "SHA-256" || ch.MaxNumber != 2000 {
		t.Fatalf("%d %v %s", code, hdr, body)
	}
	if strings.Contains(body, `"number"`) || len(ch.Challenge) != 64 || len(ch.Signature) != 64 {
		t.Fatalf("response leaks or malformed: %s", body)
	}
	if !strings.HasPrefix(ch.Salt, strings.Split(ch.Salt, "?")[0]+"?expires=") || !strings.HasSuffix(ch.Salt, "&") || len(strings.Split(ch.Salt, "?")[0]) != 32 {
		t.Fatalf("salt %q", ch.Salt)
	}
	exp, ok := access.PowExpires(ch.Salt)
	if !ok || exp.Unix() != f.now.Unix()+120 {
		t.Fatalf("expires %v %v", exp, ok)
	}
	n := powSolve(t, ch)
	secret := access.PowSecret(wp12Secret)
	if _, _, err := access.VerifyPowToken(secret, powMakeToken(ch, n), f.now); err != nil {
		t.Fatal(err)
	}
}

func TestPowTamperedAndInvalidTokens(t *testing.T) {
	f := powFixture(t, nil)
	secret := access.PowSecret(wp12Secret)
	_, ch, _, _ := f.challenge(nil)
	n := powSolve(t, ch)
	now := f.now
	flip := func(s string) string {
		b := []byte(s)
		if b[0] == '0' {
			b[0] = '1'
		} else {
			b[0] = '0'
		}
		return string(b)
	}
	good := access.PowToken{Algorithm: access.PowAlgorithm, Challenge: ch.Challenge, Number: n, Salt: ch.Salt, Signature: ch.Signature}
	enc := func(tk access.PowToken) string {
		raw, _ := json.Marshal(tk)
		return base64.StdEncoding.EncodeToString(raw)
	}
	if _, _, err := access.VerifyPowToken(secret, enc(good), now); err != nil {
		t.Fatal(err)
	}
	mut := map[string]func(*access.PowToken){
		"number+1":  func(x *access.PowToken) { x.Number++ },
		"negative":  func(x *access.PowToken) { x.Number = -1 },
		"too big":   func(x *access.PowToken) { x.Number = access.PowHardMaxNumber + 1 },
		"salt":      func(x *access.PowToken) { x.Salt = flip(x.Salt) },
		"signature": func(x *access.PowToken) { x.Signature = flip(x.Signature) },
		"challenge": func(x *access.PowToken) { x.Challenge = flip(x.Challenge) },
		"algorithm": func(x *access.PowToken) { x.Algorithm = "SHA-512" },
		"no expiry": func(x *access.PowToken) { x.Salt = strings.Split(x.Salt, "?")[0] },
		"extended expiry": func(x *access.PowToken) {
			x.Salt = strings.Split(x.Salt, "?")[0] + "?expires=9999999999&"
		},
	}
	for name, fn := range mut {
		tk := good
		fn(&tk)
		if _, _, err := access.VerifyPowToken(secret, enc(tk), now); err == nil {
			t.Fatalf("%s must fail", name)
		}
	}
	// wrong key
	if _, _, err := access.VerifyPowToken(access.PowSecret("another-secret-another-secret-12345"), enc(good), now); err == nil {
		t.Fatal("wrong key must fail")
	}
	// bad encodings and size
	for name, raw := range map[string]string{
		"empty": "", "not base64": "!!!", "not json": base64.StdEncoding.EncodeToString([]byte("nope")),
		"too long": strings.Repeat("A", access.PowMaxTokenLen+4),
	} {
		if _, _, err := access.VerifyPowToken(secret, raw, now); err == nil {
			t.Fatalf("%s must fail", name)
		}
	}
	// expiry is enforced with the injectable clock
	if _, _, err := access.VerifyPowToken(secret, enc(good), now.Add(121*time.Second)); err == nil {
		t.Fatal("expired token must fail")
	}
	if _, _, err := access.VerifyPowToken(secret, enc(good), now.Add(119*time.Second)); err != nil {
		t.Fatalf("token within ttl: %v", err)
	}
}

func TestPowLoginFlow(t *testing.T) {
	f := powFixture(t, nil)
	// missing token
	code, body := f.loginPow("alice", "right-pass", "")
	if code != 403 || !strings.Contains(body, "captcha_required:") {
		t.Fatalf("missing: %d %q", code, body)
	}
	// garbage token and tampered number are captcha_failed
	code, body = f.loginPow("alice", "right-pass", "garbage")
	if code != 403 || !strings.Contains(body, "captcha_failed:") {
		t.Fatalf("garbage: %d %q", code, body)
	}
	_, ch, _, _ := f.challenge(nil)
	n := powSolve(t, ch)
	if code, body = f.loginPow("alice", "right-pass", powMakeToken(ch, n+1)); code != 403 || !strings.Contains(body, "captcha_failed:") {
		t.Fatalf("wrong number: %d %q", code, body)
	}
	// solved token reaches the password check: wrong password is 401, and counted
	tok := powMakeToken(ch, n)
	if code, _ = f.loginPow("alice", "bad", tok); code != 401 {
		t.Fatalf("wrong password: %d", code)
	}
	// replay of the very same token fails even with the right password
	if code, body = f.loginPow("alice", "right-pass", tok); code != 403 || !strings.Contains(body, "captcha_failed:") {
		t.Fatalf("replay: %d %q", code, body)
	}
	if code, _ = f.loginPow("alice", "right-pass", f.solved(t)); code != 200 {
		t.Fatalf("success: %d", code)
	}
	// expired token
	tok = f.solved(t)
	f.advance(121 * time.Second)
	if code, body = f.loginPow("alice", "right-pass", tok); code != 403 || !strings.Contains(body, "captcha_failed:") {
		t.Fatalf("expired: %d %q", code, body)
	}
}

func TestPowFailuresDoNotCountAsPasswordFailures(t *testing.T) {
	f := powFixture(t, nil)
	for i := 0; i < 12; i++ {
		if code, _ := f.loginPow("alice", "right-pass", "bad"); code != 403 {
			t.Fatalf("attempt %d: %d", i, code)
		}
	}
	if code, _ := f.loginPow("alice", "right-pass", f.solved(t)); code != 200 {
		t.Fatalf("captcha failures must not lock the user: %d", code)
	}
	// real password failures still lock
	for i := 0; i < 5; i++ {
		f.loginPow("bob", "bad", f.solved(t))
	}
	code, _ := f.loginPow("bob", "right-pass", f.solved(t))
	if code != 429 {
		t.Fatalf("password failures must lock: %d", code)
	}
}

func TestPowCountsTowardGlobalLimit(t *testing.T) {
	f := powFixture(t, func(c *config.APIServerConfig) { c.LoginGuard.GlobalPerMin = 2 })
	f.loginPow("alice", "x", "bad")
	f.loginPow("alice", "x", "bad")
	if code, _ := f.loginPow("alice", "x", "bad"); code != 429 {
		t.Fatalf("got %d", code)
	}
}

func TestPowChallengeRateLimit(t *testing.T) {
	f := powFixture(t, func(c *config.APIServerConfig) { c.PowCaptcha.ChallengePerMinute = 3 })
	for i := 0; i < 3; i++ {
		if code, _, _, _ := f.challenge(nil); code != 200 {
			t.Fatalf("issue %d: %d", i, code)
		}
	}
	code, _, hdr, _ := f.challenge(nil)
	if code != 429 || hdr.Get("Retry-After") == "" || hdr.Get("Cache-Control") != "no-store" {
		t.Fatalf("limit: %d %v", code, hdr)
	}
	// per IP, not global
	f2 := powFixture(t, func(c *config.APIServerConfig) {
		c.PowCaptcha.ChallengePerMinute = 1
		c.TrustedProxyHeader = "X-Real-IP"
	})
	if code, _, _, _ := f2.challenge(map[string]string{"X-Real-IP": "1.1.1.1"}); code != 200 {
		t.Fatal(code)
	}
	if code, _, _, _ := f2.challenge(map[string]string{"X-Real-IP": "2.2.2.2"}); code != 200 {
		t.Fatal(code)
	}
	if code, _, _, _ := f2.challenge(map[string]string{"X-Real-IP": "1.1.1.1"}); code != 429 {
		t.Fatal(code)
	}
	f2.advance(61 * time.Second)
	if code, _, _, _ := f2.challenge(map[string]string{"X-Real-IP": "1.1.1.1"}); code != 200 {
		t.Fatal(code)
	}
	// issuing counts toward the global limiter
	f3 := powFixture(t, func(c *config.APIServerConfig) { c.LoginGuard.GlobalPerMin = 2 })
	f3.challenge(nil)
	f3.challenge(nil)
	if code, _, hdr, _ := f3.challenge(nil); code != 429 || hdr.Get("Retry-After") == "" {
		t.Fatalf("global: %d", code)
	}
}

func TestPowChallengeDisabledAndStateless(t *testing.T) {
	f := newGuardFixture(t, nil)
	if code, _, _, _ := f.challenge(nil); code != 404 {
		t.Fatalf("disabled: %d", code)
	}
	f = powFixture(t, nil)
	for i := 0; i < 5; i++ {
		f.challenge(nil)
	}
	if n := len(f.h.PowState().Used); n != 0 {
		t.Fatalf("issuing must not store state, got %d", n)
	}
}

func TestPowAdaptiveDifficulty(t *testing.T) {
	if access.PowDifficulty(300000, 0) != 300000 || access.PowDifficulty(300000, 1) != 600000 || access.PowDifficulty(300000, 2) != 1200000 ||
		access.PowDifficulty(300000, 3) != 2400000 || access.PowDifficulty(300000, 9) != 2400000 {
		t.Fatal("multiplier table")
	}
	if access.PowDifficulty(4_000_000, 3) != access.PowHardMaxNumber || access.PowDifficulty(5_000_000, 0) != access.PowHardMaxNumber {
		t.Fatal("hard cap")
	}
	f := powFixture(t, func(c *config.APIServerConfig) {
		c.PowCaptcha.MaxNumber = 1000
		c.PowCaptcha.ChallengePerMinute = 1000
	})
	max := func() int { _, ch, _, _ := f.challenge(nil); return ch.MaxNumber }
	if max() != 1000 {
		t.Fatal("base")
	}
	// 3 failures (threshold ceil(5/2)=3) -> 2x; after lock (level 1) +failures -> grows, capped at 8x
	for i := 0; i < 3; i++ {
		f.loginPow("alice", "bad", f.solved(t))
	}
	if got := max(); got != 2000 {
		t.Fatalf("after 3 failures: %d", got)
	}
	for i := 0; i < 2; i++ {
		f.loginPow("alice", "bad", f.solved(t)) // 5th failure -> lockout level 1, failures reset
	}
	if got := max(); got != 2000 {
		t.Fatalf("after first lock: %d", got)
	}
	f.advance(40 * time.Second)
	for i := 0; i < 5; i++ {
		f.loginPow("alice", "bad", f.solved(t))
	}
	if got := max(); got != 4000 {
		t.Fatalf("after second lock: %d", got)
	}
	// idle longer than the failure window resets the penalty
	f.advance(2 * time.Hour)
	if got := max(); got != 1000 {
		t.Fatalf("after idle: %d", got)
	}
	// a successful login clears it
	f.loginPow("bob", "bad", f.solved(t))
	f.loginPow("bob", "bad", f.solved(t))
	f.loginPow("bob", "bad", f.solved(t))
	if got := max(); got != 2000 {
		t.Fatalf("bob: %d", got)
	}
	f.advance(0)
	if code, _ := f.loginPow("bob", "right-pass", f.solved(t)); code != 200 {
		t.Fatal(code)
	}
	if got := max(); got != 1000 {
		t.Fatalf("after success: %d", got)
	}
}

func TestPowReplaySetIsBounded(t *testing.T) {
	st := access.NewPowState()
	now := time.Unix(1_700_000_000, 0)
	st.Now = func() time.Time { return now }
	exp := now.Add(time.Minute)
	for i := 0; i < access.PowMaxReplay+500; i++ {
		if !st.MarkUsed(fmt.Sprintf("sig-%d", i), exp) {
			t.Fatalf("fresh signature %d rejected", i)
		}
		if len(st.Used) > access.PowMaxReplay || len(st.Queue) > access.PowMaxReplay+1 {
			t.Fatalf("unbounded: %d/%d", len(st.Used), len(st.Queue))
		}
	}
	// oldest were evicted, newest are still remembered
	if st.MarkUsed(fmt.Sprintf("sig-%d", access.PowMaxReplay+499), exp) {
		t.Fatal("recent signature must be a replay")
	}
	if !st.MarkUsed("sig-0", exp) {
		t.Fatal("evicted signature is accepted again (documented trade-off)")
	}
	// expired entries are dropped before live ones
	st = access.NewPowState()
	st.Now = func() time.Time { return now }
	st.MarkUsed("old", now.Add(-time.Hour))
	for i := 0; i < access.PowMaxReplay-1; i++ {
		st.MarkUsed(fmt.Sprintf("live-%d", i), exp)
	}
	st.MarkUsed("trigger", exp)
	if _, ok := st.Used["old"]; ok || len(st.Used) != access.PowMaxReplay {
		t.Fatalf("expired entry must be purged first: %d", len(st.Used))
	}
	if st.MarkUsed("live-0", exp) {
		t.Fatal("live entry must survive")
	}
	// a flood cannot lock legitimate users out: the next fresh signature is always accepted
	if !st.MarkUsed("legit", exp) {
		t.Fatal("legit signature rejected")
	}
	// entries expire by clock
	now = now.Add(2 * time.Minute)
	if !st.MarkUsed("live-1", now.Add(time.Minute)) {
		t.Fatal("expired replay entry must be reusable")
	}
}

func TestPowIPWindowsAreBounded(t *testing.T) {
	st := access.NewPowState()
	now := time.Unix(1_700_000_000, 0)
	st.Now = func() time.Time { return now }
	for i := 0; i < access.PowMaxIPWindows+300; i++ {
		st.AllowIssue(fmt.Sprintf("10.%d.%d.%d", i>>16, (i>>8)&255, i&255), 30)
		if len(st.Ips) > access.PowMaxIPWindows {
			t.Fatalf("unbounded %d", len(st.Ips))
		}
	}
}

func TestAuthOptionsCaptchaModes(t *testing.T) {
	get := func(f *guardFixture) map[string]any {
		resp, err := f.app.Test(httptest.NewRequest(http.MethodGet, "/api/auth_options", nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	out := get(newGuardFixture(t, nil))
	if out["captcha"] != "none" || out["pow"].(map[string]any)["enabled"] != false || out["turnstile"].(map[string]any)["enabled"] != false {
		t.Fatalf("none: %v", out)
	}
	out = get(powFixture(t, nil))
	pow := out["pow"].(map[string]any)
	if out["captcha"] != "pow" || pow["enabled"] != true || pow["max_number"] != float64(2000) || out["turnstile"].(map[string]any)["enabled"] != false {
		t.Fatalf("pow: %v", out)
	}
	out = get(powFixture(t, func(c *config.APIServerConfig) { c.PowCaptcha.MaxNumber = 0 }))
	if out["pow"].(map[string]any)["max_number"] != float64(300000) {
		t.Fatalf("default max_number: %v", out)
	}
	out = get(turnstileFixture(t))
	if out["captcha"] != "turnstile" || out["pow"].(map[string]any)["enabled"] != false || out["turnstile"].(map[string]any)["site_key"] != "1x00000000000000000000AA" {
		t.Fatalf("turnstile: %v", out)
	}
}
