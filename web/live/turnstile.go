package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const (
	turnstileVerifyURL = "https://challenges.cloudflare.com/turnstile/v0/siteverify"
	turnstileTimeout   = 5 * time.Second
	turnstileAttempts  = 2
	turnstileMaxToken  = 2048 // Cloudflare documents a 2048 character limit

	// Stable identifiers placed in the error message for the frontend.
	errCaptchaRequired    = "captcha_required"
	errCaptchaFailed      = "captcha_failed"
	errCaptchaUnavailable = "captcha_unavailable"
)

// httpDoer abstracts *http.Client so tests can inject a fake transport.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// turnstileHTTP is the client used for siteverify calls; tests replace it.
var turnstileHTTP httpDoer = &http.Client{Timeout: turnstileTimeout}

var errTurnstileUnavailable = errors.New("turnstile verification unavailable")

type turnstileResult struct {
	Success    bool     `json:"success"`
	ErrorCodes []string `json:"error-codes"`
}

// verifyTurnstile validates a token with Cloudflare. It returns (true, nil) on success, (false, nil) when the
// token is rejected and errTurnstileUnavailable when no verdict could be obtained (callers must fail closed).
func verifyTurnstile(ctx context.Context, client httpDoer, endpoint, secret, token, remoteIP string) (bool, error) {
	if token == "" || len(token) > turnstileMaxToken {
		return false, nil
	}
	form := url.Values{"secret": {secret}, "response": {token}}
	if remoteIP != "" {
		form.Set("remoteip", remoteIP)
	}
	var lastErr error
	for attempt := 0; attempt < turnstileAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return false, errTurnstileUnavailable
			case <-time.After(200 * time.Millisecond):
			}
		}
		cctx, cancel := context.WithTimeout(ctx, turnstileTimeout)
		req, err := http.NewRequestWithContext(cctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			cancel()
			return false, errTurnstileUnavailable
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		cancel()
		if rerr != nil || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("siteverify status=%d err=%v", resp.StatusCode, rerr)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			log.Warn("turnstile siteverify rejected request", zap.Int("status", resp.StatusCode))
			return false, errTurnstileUnavailable
		}
		var res turnstileResult
		if err := json.Unmarshal(body, &res); err != nil {
			lastErr = err
			continue
		}
		if res.Success {
			return true, nil
		}
		for _, code := range res.ErrorCodes {
			switch code {
			case "missing-input-secret", "invalid-input-secret", "internal-error":
				// server-side misconfiguration or Cloudflare fault: not the user's fault, fail closed as unavailable
				log.Error("turnstile siteverify error", zap.Strings("codes", res.ErrorCodes))
				return false, errTurnstileUnavailable
			}
		}
		return false, nil
	}
	log.Warn("turnstile siteverify unreachable", zap.Error(lastErr))
	return false, errTurnstileUnavailable
}

// checkCaptcha enforces the enabled login captcha (built-in proof of work or Turnstile).
func (h *apiHandlers) checkCaptcha(c *fiber.Ctx, cfg *config.APIServerConfig, token, powToken, ip string) error {
	switch captchaMode(cfg) {
	case "pow":
		return h.checkPow(cfg, powToken, ip)
	case "turnstile":
	default:
		return nil
	}
	if strings.TrimSpace(token) == "" {
		log.Info("login captcha required", zap.String("ip", ip))
		return fiber.NewError(fiber.StatusForbidden, errCaptchaRequired+": captcha token is required")
	}
	secret := cfg.Turnstile.ResolveSecret()
	if secret == "" {
		log.Error("turnstile enabled but secret is missing", zap.String("ip", ip))
		return fiber.NewError(fiber.StatusServiceUnavailable, errCaptchaUnavailable+": captcha is not configured")
	}
	ok, err := verifyTurnstile(c.UserContext(), turnstileHTTP, turnstileVerifyURL, secret, token, ip)
	if err != nil {
		return fiber.NewError(fiber.StatusServiceUnavailable, errCaptchaUnavailable+": captcha verification service unreachable, try again later")
	}
	if !ok {
		log.Warn("login captcha failed", zap.String("ip", ip))
		return fiber.NewError(fiber.StatusForbidden, errCaptchaFailed+": captcha verification failed")
	}
	return nil
}

func (h *apiHandlers) getAuthOptions(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	ts := map[string]any{"enabled": false, "site_key": ""}
	if cfg := h.configView(); cfg != nil && cfg.APIServer != nil && cfg.APIServer.Turnstile.Enable {
		ts["enabled"] = true
		ts["site_key"] = cfg.APIServer.Turnstile.SiteKey
	}
	pow := map[string]any{"enabled": false, "max_number": 0}
	if cfg := h.configView(); cfg != nil && cfg.APIServer != nil && cfg.APIServer.PowCaptcha.Enable {
		pow["enabled"] = true
		pow["max_number"] = cfg.APIServer.PowCaptcha.Resolved().MaxNumber
	}
	var api *config.APIServerConfig
	if cfg := h.configView(); cfg != nil {
		api = cfg.APIServer
	}
	return c.JSON(fiber.Map{"captcha": captchaMode(api), "turnstile": ts, "pow": pow})
}
