package live

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// Built-in proof-of-work captcha (ALTCHA v1 style, SHA-256 + HMAC). The server hands out a signed challenge
// hex(sha256(salt+number)) without revealing number; the client brute-forces number in [0, maxnumber] and
// returns it with the signed challenge as the login pow_token. It raises the CPU cost of every password guess;
// it does not prove the client is human.
const (
	powAlgorithm     = "SHA-256"
	powMaxTokenLen   = 2048
	powHardMaxNumber = config.MaxPowMaxNumber // server-side cap on accepted/issued numbers
	powMaxReplay     = 20000                  // upper bound of remembered signatures
	powReplayMargin  = 5 * time.Second
	powMaxMultiplier = 8
	powMaxIPWindows  = 10000
	powSecretLabel   = "banbot-pow-captcha"
)

var errPowInvalid = errors.New("invalid pow token")

type powToken struct {
	Algorithm string `json:"algorithm"`
	Challenge string `json:"challenge"`
	Number    int64  `json:"number"`
	Salt      string `json:"salt"`
	Signature string `json:"signature"`
}

type powChallengeResp struct {
	Algorithm string `json:"algorithm"`
	Challenge string `json:"challenge"`
	MaxNumber int    `json:"maxnumber"`
	Salt      string `json:"salt"`
	Signature string `json:"signature"`
}

type powUsed struct {
	sig   string
	until time.Time
}

type powIPWindow struct {
	start time.Time
	count int
}

// powState holds the in-process anti-replay set and the challenge rate limiter of one handler set.
type powState struct {
	mu    sync.Mutex
	now   func() time.Time
	used  map[string]time.Time // signature -> retain-until
	queue []powUsed            // insertion order, oldest first
	ips   map[string]*powIPWindow
}

func newPowState() *powState {
	return &powState{now: time.Now, used: map[string]time.Time{}, ips: map[string]*powIPWindow{}}
}

// powSecret derives the captcha HMAC key from the JWT secret so the JWT key itself is never used directly.
func powSecret(jwtSecret string) []byte {
	m := hmac.New(sha256.New, []byte(jwtSecret))
	m.Write([]byte(powSecretLabel))
	return m.Sum(nil)
}

func powHash(salt string, number int64) string {
	sum := sha256.Sum256([]byte(salt + strconv.FormatInt(number, 10)))
	return hex.EncodeToString(sum[:])
}

func powSign(secret []byte, challenge string) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(challenge))
	return hex.EncodeToString(m.Sum(nil))
}

// powNewChallenge builds a challenge with a fixed number; issuePow draws it randomly.
func powNewChallenge(secret []byte, saltHex string, expires time.Time, number int64, maxNumber int) powChallengeResp {
	salt := saltHex + "?expires=" + strconv.FormatInt(expires.Unix(), 10) + "&"
	ch := powHash(salt, number)
	return powChallengeResp{Algorithm: powAlgorithm, Challenge: ch, MaxNumber: maxNumber, Salt: salt, Signature: powSign(secret, ch)}
}

func issuePow(secret []byte, now time.Time, ttl time.Duration, maxNumber int) (powChallengeResp, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(int64(maxNumber)+1))
	if err != nil {
		return powChallengeResp{}, err
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return powChallengeResp{}, err
	}
	return powNewChallenge(secret, hex.EncodeToString(raw), now.Add(ttl), n.Int64(), maxNumber), nil
}

// powExpires extracts the expiry from a salt of the form "<salt>?expires=<unix>&".
func powExpires(salt string) (time.Time, bool) {
	i := strings.Index(salt, "?expires=")
	if i < 0 {
		return time.Time{}, false
	}
	rest := salt[i+len("?expires="):]
	end := strings.IndexByte(rest, '&')
	if end <= 0 {
		return time.Time{}, false
	}
	sec, err := strconv.ParseInt(rest[:end], 10, 64)
	if err != nil || sec <= 0 {
		return time.Time{}, false
	}
	return time.Unix(sec, 0), true
}

// verifyPowToken checks everything except replay and returns the signature and challenge expiry.
func verifyPowToken(secret []byte, raw string, now time.Time) (sig string, expires time.Time, err error) {
	if raw == "" || len(raw) > powMaxTokenLen {
		return "", time.Time{}, errPowInvalid
	}
	buf, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return "", time.Time{}, errPowInvalid
	}
	var t powToken
	if err := json.Unmarshal(buf, &t); err != nil {
		return "", time.Time{}, errPowInvalid
	}
	if t.Algorithm != powAlgorithm || t.Number < 0 || t.Number > powHardMaxNumber {
		return "", time.Time{}, errPowInvalid
	}
	if !hmac.Equal([]byte(powSign(secret, t.Challenge)), []byte(t.Signature)) {
		return "", time.Time{}, errPowInvalid
	}
	exp, ok := powExpires(t.Salt)
	if !ok || !now.Before(exp) {
		return "", time.Time{}, errPowInvalid
	}
	if subtle.ConstantTimeCompare([]byte(powHash(t.Salt, t.Number)), []byte(t.Challenge)) != 1 {
		return "", time.Time{}, errPowInvalid
	}
	return t.Signature, exp, nil
}

// markUsed records a signature and reports false when it was already used. Memory stays bounded: when the set is
// full, expired items are dropped first and then the oldest items.
func (p *powState) markUsed(sig string, expires time.Time) bool {
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if until, ok := p.used[sig]; ok && now.Before(until) {
		return false
	}
	if len(p.used) >= powMaxReplay {
		kept := p.queue[:0]
		for _, u := range p.queue {
			if until, ok := p.used[u.sig]; ok && until.Equal(u.until) {
				if now.Before(u.until) {
					kept = append(kept, u)
				} else {
					delete(p.used, u.sig)
				}
			}
		}
		p.queue = kept
		for len(p.used) >= powMaxReplay && len(p.queue) > 0 {
			delete(p.used, p.queue[0].sig)
			p.queue = p.queue[1:]
		}
	}
	until := expires.Add(powReplayMargin)
	p.used[sig] = until
	p.queue = append(p.queue, powUsed{sig: sig, until: until})
	return true
}

// allowIssue applies the per-IP challenge rate limit (fixed one-minute window). It returns the seconds to wait.
func (p *powState) allowIssue(ip string, perMin int) int {
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.ips[ip]
	if w == nil {
		if len(p.ips) >= powMaxIPWindows {
			for k, v := range p.ips {
				if now.Sub(v.start) >= time.Minute || now.Before(v.start) {
					delete(p.ips, k)
				}
			}
			for k := range p.ips {
				if len(p.ips) < powMaxIPWindows {
					break
				}
				delete(p.ips, k)
			}
		}
		w = &powIPWindow{start: now}
		p.ips[ip] = w
	}
	if now.Sub(w.start) >= time.Minute || now.Before(w.start) {
		w.start, w.count = now, 0
	}
	w.count++
	if w.count > perMin {
		return ceilSec(w.start.Add(time.Minute).Sub(now))
	}
	return 0
}

// powDifficulty scales the base max number by 2^penalty (penalty 0..3), capped at 8x and the hard cap.
func powDifficulty(base, penalty int) int {
	if penalty < 0 {
		penalty = 0
	}
	mult := 1 << uint(penalty)
	if mult > powMaxMultiplier {
		mult = powMaxMultiplier
	}
	n := base * mult
	if n > powHardMaxNumber {
		n = powHardMaxNumber
	}
	return n
}

var (
	powMu     sync.Mutex
	powStates = map[*apiHandlers]*powState{}
)

func (h *apiHandlers) powState() *powState {
	powMu.Lock()
	defer powMu.Unlock()
	s := powStates[h]
	if s == nil {
		s = newPowState()
		powStates[h] = s
	}
	return s
}

// captchaChallenge issues a stateless signed proof-of-work challenge.
func (h *apiHandlers) captchaChallenge(ctx context.Context) (powChallengeResp, error) {
	p, _ := op.PrincipalFrom(ctx)
	cfg := h.configView()
	if cfg == nil || cfg.APIServer == nil || !cfg.APIServer.PowCaptcha.Enable {
		return powChallengeResp{}, fiber.NewError(fiber.StatusNotFound, "pow captcha is not enabled")
	}
	api := cfg.APIServer
	pc := api.PowCaptcha.Resolved()
	ip := p.IP
	st := h.powState()
	if wait := st.allowIssue(ip, pc.ChallengePerMinute); wait > 0 {
		return powChallengeResp{}, rateLimited("captcha_challenge", ip, "", wait, false)
	}
	guard, guardCfg := h.loginLimiter(), h.guardConfig()
	if wait := guard.allowGlobal(guardCfg); wait > 0 {
		return powChallengeResp{}, rateLimited("captcha_challenge", ip, "", wait, true)
	}
	if strings.TrimSpace(api.JWTSecretKey) == "" {
		return powChallengeResp{}, fiber.NewError(fiber.StatusServiceUnavailable, errCaptchaUnavailable+": captcha is not configured")
	}
	maxNumber := powDifficulty(pc.MaxNumber, guard.ipPenalty(guardCfg, ip))
	return issuePow(powSecret(api.JWTSecretKey), st.now(), time.Duration(pc.TTLSeconds)*time.Second, maxNumber)
}

// checkPow enforces the proof-of-work captcha for a login request.
func (h *apiHandlers) checkPow(cfg *config.APIServerConfig, token, ip string) error {
	if strings.TrimSpace(token) == "" {
		log.Info("login captcha required", zap.String("ip", ip))
		return fiber.NewError(fiber.StatusForbidden, errCaptchaRequired+": pow_token is required")
	}
	if strings.TrimSpace(cfg.JWTSecretKey) == "" {
		return fiber.NewError(fiber.StatusServiceUnavailable, errCaptchaUnavailable+": captcha is not configured")
	}
	st := h.powState()
	sig, exp, err := verifyPowToken(powSecret(cfg.JWTSecretKey), token, st.now())
	if err != nil || !st.markUsed(sig, exp) {
		log.Warn("login captcha failed", zap.String("ip", ip))
		return fiber.NewError(fiber.StatusForbidden, errCaptchaFailed+": captcha verification failed")
	}
	return nil
}

// captchaMode names the active login captcha: "pow", "turnstile" or "none".
func captchaMode(cfg *config.APIServerConfig) string {
	switch {
	case cfg == nil:
		return "none"
	case cfg.PowCaptcha.Enable:
		return "pow"
	case cfg.Turnstile.Enable:
		return "turnstile"
	}
	return "none"
}
