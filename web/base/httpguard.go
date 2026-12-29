package base

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"

	"net"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/basicauth"
	"github.com/gofiber/fiber/v2/middleware/recover"
)

// AuthUserKey is the fiber local that holds the Basic-auth user name of an authenticated request.
type AuthUserKey struct{}

// NewApp builds a fiber app with the shared error handler, JSON encoder and panic recovery.
func NewApp() *fiber.App {
	app := fiber.New(fiber.Config{AppName: "banbot", Immutable: true, ErrorHandler: ErrHandler, JSONEncoder: utils.Marshal})
	app.Use(recover.New())
	return app
}

// NewGuardedApp builds the app of the developer Web UI. With a password every request needs Basic
// auth and every write the same origin; without one only loopback hosts are served. No CORS is
// offered: a credentialed wildcard policy would let any site drive the authenticated session.
// Either way a request whose credential does not verify is answered 401, never served anonymously.
func NewGuardedApp(password string) *fiber.App {
	app := NewApp()
	if password != "" {
		app.Use(BasicAuth(password), SameOriginWrites)
	} else {
		app.Use(LoopbackOnly)
	}
	return app
}

// BasicAuth requires the user "banbot" and the password.
func BasicAuth(password string) fiber.Handler {
	expected := sha256.Sum256([]byte(password))
	return basicauth.New(basicauth.Config{
		ContextUsername: AuthUserKey{},
		Unauthorized: func(c *fiber.Ctx) error {
			c.Set(fiber.HeaderWWWAuthenticate, `Basic realm="BanBot WebUI"`)
			return c.SendStatus(fiber.StatusUnauthorized)
		},
		Authorizer: func(user, supplied string) bool {
			hash := sha256.Sum256([]byte(supplied))
			return subtle.ConstantTimeCompare(expected[:], hash[:]) == 1 && user == "banbot"
		},
	})
}

// IsLoopbackHost reports whether host names the local machine.
func IsLoopbackHost(host string) bool {
	host = strings.Trim(host, "[]")
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

// SameOriginWrites enforces the same-origin rule globally for every write and WebSocket upgrade, so
// a route cannot be exposed by forgetting a per-route check. Public read-only endpoints are GETs.
func SameOriginWrites(c *fiber.Ctx) error {
	switch c.Method() {
	case fiber.MethodGet, fiber.MethodHead, fiber.MethodOptions:
		if !strings.EqualFold(c.Get(fiber.HeaderUpgrade), "websocket") {
			return c.Next()
		}
	}
	if !SameOrigin(c) {
		return fiber.ErrForbidden
	}
	return c.Next()
}

// LoopbackOnly serves only requests addressed to a loopback authority, then applies SameOriginWrites.
// It has no password to check a credential against, so a request that sends one is refused.
func LoopbackOnly(c *fiber.Ctx) error {
	if len(c.Request().Header.PeekAll(fiber.HeaderAuthorization)) > 0 {
		return fiber.NewError(fiber.StatusUnauthorized,
			"this server has no password, so it accepts no Authorization header; remove it")
	}
	host := string(c.Context().Host())
	authority, err := url.Parse("http://" + host)
	if err != nil || authority.Host != host || authority.User != nil ||
		!IsLoopbackHost(authority.Hostname()) || originPort(authority) == 0 {
		return fiber.ErrForbidden
	}
	return SameOriginWrites(c)
}

// SameOriginGuard rejects cross-origin requests and marks the reply uncacheable.
func SameOriginGuard(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if !SameOrigin(c) {
		return fiber.ErrForbidden
	}
	return c.Next()
}

// JSONOnly rejects bodies that are not application/json.
func JSONOnly(c *fiber.Ctx) error {
	if !c.Is("json") {
		return fiber.NewError(fiber.StatusUnsupportedMediaType, "expected application/json")
	}
	return c.Next()
}

// SameOrigin reports whether the Fetch metadata, Origin and Referer of the request all name the
// authority it was sent to.
func SameOrigin(c *fiber.Ctx) bool {
	header := &c.Request().Header
	fetchSite := header.PeekAll("Sec-Fetch-Site")
	if len(fetchSite) > 1 {
		return false
	}
	if len(fetchSite) == 1 && string(fetchSite[0]) != "same-origin" && string(fetchSite[0]) != "none" {
		return false
	}
	scheme := "http"
	if c.Context().IsTLS() {
		scheme = "https"
	}
	host := string(header.Host())
	target, err := url.Parse(scheme + "://" + host)
	if err != nil || target.User != nil || target.Host != host || target.Hostname() == "" {
		return false
	}
	port := originPort(target)
	if port == 0 {
		return false
	}
	for _, name := range []string{fiber.HeaderOrigin, fiber.HeaderReferer} {
		values := header.PeekAll(name)
		if len(values) == 0 {
			continue
		}
		if len(values) != 1 {
			return false
		}
		value := string(values[0])
		u, err := url.Parse(value)
		if err != nil || u.User != nil || u.Hostname() == "" || u.Scheme != scheme ||
			strings.ContainsAny(value, "#\\") ||
			(name == fiber.HeaderOrigin && (u.Path != "" || strings.Contains(value, "?"))) {
			return false
		}
		if !strings.EqualFold(u.Hostname(), target.Hostname()) || originPort(u) != port {
			return false
		}
	}
	return true
}

func originPort(u *url.URL) int {
	if port := u.Port(); port != "" {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			return 0
		}
		return int(value)
	}
	if strings.HasSuffix(u.Host, ":") {
		return 0
	}
	if u.Scheme == "https" {
		return 443
	}
	return 80
}

// ListenWithContext serves app until ctx is done, then shuts it down.
func ListenWithContext(ctx context.Context, app *fiber.App, address string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stopped := make(chan struct{})
	defer close(stopped)
	goroutine.Go(ctx, "base.ListenWithContext", func() {
		select {
		case <-ctx.Done():
			_ = app.Shutdown()
		case <-stopped:
		}
	})
	return app.Listen(address)
}

// OpenURL returns the address to open in the local browser, or "" when the Web UI must not open
// one: disabled, running in a container, bound to a non-loopback host or no desktop session.
func OpenURL(enabled bool, host string, port int, docker, desktop bool, lang string) string {
	host = strings.Trim(host, "[]")
	if !enabled || docker || !desktop || !IsLoopbackHost(host) {
		return ""
	}
	openURL := "http://" + net.JoinHostPort(host, strconv.Itoa(port))
	if lang == "zh-CN" {
		openURL += "/zh-CN"
	}
	return openURL
}

// HasDesktopSession reports whether a browser can be shown: always on Windows and macOS, on other
// systems only inside a graphical session.
func HasDesktopSession() bool {
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return true
	}
	return os.Getenv("DISPLAY") != "" || os.Getenv("WAYLAND_DISPLAY") != ""
}

// OwnerPrincipal is the caller of a developer Web route: the owner of the machine, at the highest level, with the
// same-origin verdict of the request. The guarded app has already authenticated the request, so every dev route
// mounts its operations with this resolver; nothing is granted by omitting one.
func OwnerPrincipal(c *fiber.Ctx) (op.Principal, error) {
	return op.Principal{Level: op.Edit, IP: strings.Clone(c.IP()), SameOrigin: SameOrigin(c)}, nil
}
