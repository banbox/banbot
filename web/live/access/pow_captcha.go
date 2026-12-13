package access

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
	PowAlgorithm     = "SHA-256"
	PowMaxTokenLen   = 2048
	PowHardMaxNumber = config.MaxPowMaxNumber // server-side cap on accepted/issued numbers
	PowMaxReplay     = 20000                  // upper bound of remembered signatures
	powReplayMargin  = 5 * time.Second
	powMaxMultiplier = 8
	PowMaxIPWindows  = 10000
	powSecretLabel   = "banbot-pow-captcha"
)

var errPowInvalid = errors.New("invalid pow token")

type PowToken struct {
	Algorithm string `json:"algorithm"`
	Challenge string `json:"challenge"`
	Number    int64  `json:"number"`
	Salt      string `json:"salt"`
	Signature string `json:"signature"`
}

type PowChallengeResp struct {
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
	Now   func() time.Time
	Used  map[string]time.Time // signature -> retain-until
	Queue []powUsed            // insertion order, oldest first
	Ips   map[string]*powIPWindow
}

func NewPowState() *powState {
	return &powState{Now: time.Now, Used: map[string]time.Time{}, Ips: map[string]*powIPWindow{}}
}

// powSecret derives the captcha HMAC key from the JWT secret so the JWT key itself is never used directly.
func PowSecret(jwtSecret string) []byte {
	m := hmac.New(sha256.New, []byte(jwtSecret))
	m.Write([]byte(powSecretLabel))
	return m.Sum(nil)
}

func PowHash(salt string, number int64) string {
	sum := sha256.Sum256([]byte(salt + strconv.FormatInt(number, 10)))
	return hex.EncodeToString(sum[:])
}

func PowSign(secret []byte, challenge string) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(challenge))
	return hex.EncodeToString(m.Sum(nil))
}

// powNewChallenge builds a challenge with a fixed number; issuePow draws it randomly.
func PowNewChallenge(secret []byte, saltHex string, expires time.Time, number int64, maxNumber int) PowChallengeResp {
	salt := saltHex + "?expires=" + strconv.FormatInt(expires.Unix(), 10) + "&"
	ch := PowHash(salt, number)
	return PowChallengeResp{Algorithm: PowAlgorithm, Challenge: ch, MaxNumber: maxNumber, Salt: salt, Signature: PowSign(secret, ch)}
}

func issuePow(secret []byte, now time.Time, ttl time.Duration, maxNumber int) (PowChallengeResp, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(int64(maxNumber)+1))
	if err != nil {
		return PowChallengeResp{}, err
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return PowChallengeResp{}, err
	}
	return PowNewChallenge(secret, hex.EncodeToString(raw), now.Add(ttl), n.Int64(), maxNumber), nil
}

// powExpires extracts the expiry from a salt of the form "<salt>?expires=<unix>&".
func PowExpires(salt string) (time.Time, bool) {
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
func VerifyPowToken(secret []byte, raw string, now time.Time) (sig string, expires time.Time, err error) {
	if raw == "" || len(raw) > PowMaxTokenLen {
		return "", time.Time{}, errPowInvalid
	}
	buf, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return "", time.Time{}, errPowInvalid
	}
	var t PowToken
	if err := json.Unmarshal(buf, &t); err != nil {
		return "", time.Time{}, errPowInvalid
	}
	if t.Algorithm != PowAlgorithm || t.Number < 0 || t.Number > PowHardMaxNumber {
		return "", time.Time{}, errPowInvalid
	}
	if !hmac.Equal([]byte(PowSign(secret, t.Challenge)), []byte(t.Signature)) {
		return "", time.Time{}, errPowInvalid
	}
	exp, ok := PowExpires(t.Salt)
	if !ok || !now.Before(exp) {
		return "", time.Time{}, errPowInvalid
	}
	if subtle.ConstantTimeCompare([]byte(PowHash(t.Salt, t.Number)), []byte(t.Challenge)) != 1 {
		return "", time.Time{}, errPowInvalid
	}
	return t.Signature, exp, nil
}

// markUsed records a signature and reports false when it was already used. Memory stays bounded: when the set is
// full, expired items are dropped first and then the oldest items.
func (p *powState) MarkUsed(sig string, expires time.Time) bool {
	now := p.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if until, ok := p.Used[sig]; ok && now.Before(until) {
		return false
	}
	if len(p.Used) >= PowMaxReplay {
		kept := p.Queue[:0]
		for _, u := range p.Queue {
			if until, ok := p.Used[u.sig]; ok && until.Equal(u.until) {
				if now.Before(u.until) {
					kept = append(kept, u)
				} else {
					delete(p.Used, u.sig)
				}
			}
		}
		p.Queue = kept
		for len(p.Used) >= PowMaxReplay && len(p.Queue) > 0 {
			delete(p.Used, p.Queue[0].sig)
			p.Queue = p.Queue[1:]
		}
	}
	until := expires.Add(powReplayMargin)
	p.Used[sig] = until
	p.Queue = append(p.Queue, powUsed{sig: sig, until: until})
	return true
}

// allowIssue applies the per-IP challenge rate limit (fixed one-minute window). It returns the seconds to wait.
func (p *powState) AllowIssue(ip string, perMin int) int {
	now := p.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.Ips[ip]
	if w == nil {
		if len(p.Ips) >= PowMaxIPWindows {
			for k, v := range p.Ips {
				if now.Sub(v.start) >= time.Minute || now.Before(v.start) {
					delete(p.Ips, k)
				}
			}
			for k := range p.Ips {
				if len(p.Ips) < PowMaxIPWindows {
					break
				}
				delete(p.Ips, k)
			}
		}
		w = &powIPWindow{start: now}
		p.Ips[ip] = w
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
func PowDifficulty(base, penalty int) int {
	if penalty < 0 {
		penalty = 0
	}
	mult := 1 << uint(penalty)
	if mult > powMaxMultiplier {
		mult = powMaxMultiplier
	}
	n := base * mult
	if n > PowHardMaxNumber {
		n = PowHardMaxNumber
	}
	return n
}

var (
	powMu     sync.Mutex
	powStates = map[*Access]*powState{}
)

func (h *Access) PowState() *powState {
	powMu.Lock()
	defer powMu.Unlock()
	s := powStates[h]
	if s == nil {
		s = NewPowState()
		powStates[h] = s
	}
	return s
}

// captchaChallenge issues a stateless signed proof-of-work challenge.
func (h *Access) captchaChallenge(ctx context.Context) (PowChallengeResp, error) {
	p, _ := op.PrincipalFrom(ctx)
	cfg := h.ConfigView()
	if cfg == nil || cfg.APIServer == nil || !cfg.APIServer.PowCaptcha.Enable {
		return PowChallengeResp{}, fiber.NewError(fiber.StatusNotFound, "pow captcha is not enabled")
	}
	api := cfg.APIServer
	pc := api.PowCaptcha.Resolved()
	ip := p.IP
	st := h.PowState()
	if wait := st.AllowIssue(ip, pc.ChallengePerMinute); wait > 0 {
		return PowChallengeResp{}, rateLimited("captcha_challenge", ip, "", wait, false)
	}
	guard, guardCfg := h.LoginLimiter(), h.guardConfig()
	if wait := guard.allowGlobal(guardCfg); wait > 0 {
		return PowChallengeResp{}, rateLimited("captcha_challenge", ip, "", wait, true)
	}
	if strings.TrimSpace(api.JWTSecretKey) == "" {
		return PowChallengeResp{}, fiber.NewError(fiber.StatusServiceUnavailable, errCaptchaUnavailable+": captcha is not configured")
	}
	maxNumber := PowDifficulty(pc.MaxNumber, guard.ipPenalty(guardCfg, ip))
	return issuePow(PowSecret(api.JWTSecretKey), st.Now(), time.Duration(pc.TTLSeconds)*time.Second, maxNumber)
}

// checkPow enforces the proof-of-work captcha for a login request.
func (h *Access) checkPow(cfg *config.APIServerConfig, token, ip string) error {
	if strings.TrimSpace(token) == "" {
		log.Info("login captcha required", zap.String("ip", ip))
		return fiber.NewError(fiber.StatusForbidden, errCaptchaRequired+": pow_token is required")
	}
	if strings.TrimSpace(cfg.JWTSecretKey) == "" {
		return fiber.NewError(fiber.StatusServiceUnavailable, errCaptchaUnavailable+": captcha is not configured")
	}
	st := h.PowState()
	sig, exp, err := VerifyPowToken(PowSecret(cfg.JWTSecretKey), token, st.Now())
	if err != nil || !st.MarkUsed(sig, exp) {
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
