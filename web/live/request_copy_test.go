package live

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unsafe"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
)

// The apps of these tests are not Immutable, like an application that embeds the routes: overwriting a request
// buffer inside the handler shows whether a kept string still points into it.

func serveOnce(t *testing.T, app *fiber.App, req *http.Request) {
	t.Helper()
	res, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode >= 300 {
		t.Fatalf("status %d: %s", res.StatusCode, body)
	}
}

func overwrite(c *fiber.Ctx, headers ...string) {
	for _, name := range headers {
		c.Request().Header.Set(name, strings.Repeat("z", len(c.Get(name))))
	}
}

func TestPairedScopeSurvivesLaterRequests(t *testing.T) {
	app, h, _ := pairedApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	key := pairKey(t, app, "trade")
	for _, account := range []string{"zzz", "xyz", "no-manager"} {
		for range 3 {
			connectCall(t, app, http.MethodGet, "/api/bot/connect/tokens", "", account, nil, nil)
		}
	}
	st, err := h.ConnectService().Store()
	if err != nil {
		t.Fatal(err)
	}
	tok, err := st.Lookup(key.id)
	if err != nil || len(tok.Scope) != 1 || tok.Scope[0] != "acc" || tok.Label != "Desk assistant trade" {
		t.Fatalf("scope %q label %q err %v", tok.Scope, tok.Label, err)
	}
}

func TestRequestStringsAreCopied(t *testing.T) {
	h := newPreAuthEnv(t, false).h

	t.Run("principal and account", func(t *testing.T) {
		app := fiber.New()
		var principal op.Principal
		var account string
		app.Get("/", func(c *fiber.Ctx) error {
			c.Locals("accounts", map[string]string{"acc": "admin"})
			var err error
			principal, err = h.RequestPrincipal(c)
			if err != nil {
				return err
			}
			if err = h.WithStatusAccount(c, func(a string) error { account = a; return nil }); err != nil {
				return err
			}
			overwrite(c, "X-Account", "Host")
			return nil
		})
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Host = "first.example"
		req.Header.Set("Host", req.Host)
		req.Header.Set("X-Account", "acc")
		serveOnce(t, app, req)
		if principal.Account != "acc" || account != "acc" || principal.Origin != "http://first.example" {
			t.Fatalf("principal %q account %q origin %q", principal.Account, account, principal.Origin)
		}
	})

	t.Run("client address", func(t *testing.T) {
		app := fiber.New(fiber.Config{ProxyHeader: "X-Real-IP"})
		var got string
		app.Get("/", func(c *fiber.Ctx) error {
			got = h.ClientIP(c)
			overwrite(c, "X-Real-IP")
			return nil
		})
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("X-Real-IP", "192.168.1.1")
		serveOnce(t, app, req)
		if got != "192.168.1.1" {
			t.Fatalf("address %q", got)
		}
	})

	t.Run("idempotency key and query", func(t *testing.T) {
		app := fiber.New()
		type in struct {
			Name string   `query:"name"`
			Tags []string `query:"tags"`
		}
		var got in
		var key string
		op.Fiber(app, op.FiberOptions{}, op.Operation[*struct{}, in, struct{}]{
			Meta: op.Meta{Name: "probe", Summary: "probe", Path: "/q", Level: op.Read},
			Handle: func(ctx context.Context, _ *struct{}, req in) (struct{}, error) {
				got = req
				p, _ := op.PrincipalFrom(ctx)
				key = p.IdempotencyKey
				return struct{}{}, nil
			},
		}.Bind(&struct{}{}))
		wrapped := fiber.New()
		wrapped.Use(func(c *fiber.Ctx) error {
			err := c.Next()
			overwrite(c, "Idempotency-Key")
			c.Context().QueryArgs().Set("name", "zzzz")
			c.Context().QueryArgs().Set("tags", "zz")
			return err
		})
		wrapped.Mount("/", app)
		req := httptest.NewRequest(http.MethodGet, "/q?name=abcd&tags=ef", nil)
		req.Header.Set("Idempotency-Key", "key-1")
		serveOnce(t, wrapped, req)
		if got.Name != "abcd" || len(got.Tags) != 1 || got.Tags[0] != "ef" || key != "key-1" {
			t.Fatalf("query %+v key %q", got, key)
		}
	})

	t.Run("converted MCP request", func(t *testing.T) {
		var host, header string
		inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { host, header = r.Host, r.Header.Get("X-Probe") })
		app := fiber.New()
		app.Get("/", func(c *fiber.Ctx) error {
			if err := adaptor.HTTPHandler(op.CloneRequest(inner))(c); err != nil {
				return err
			}
			overwrite(c, "X-Probe", "Host")
			return nil
		})
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Host = "first.example"
		req.Header.Set("Host", req.Host)
		req.Header.Set("X-Probe", "value")
		serveOnce(t, app, req)
		if host != "first.example" || header != "value" {
			t.Fatalf("host %q header %q", host, header)
		}
	})
}

func TestPairingStoreCopiesItsStrings(t *testing.T) {
	store, err := pairing.OpenStore(t.TempDir()+"/tokens.json", pairing.Policy{})
	if err != nil {
		t.Fatal(err)
	}
	buf := []byte("owner acc name source")
	view := func(from, to int) string { return unsafe.String(&buf[from], to-from) }
	creator := pairing.Creator{Name: view(0, 5), Human: true, MaxLevel: pairing.LevelTrade}
	code, err := store.NewCode(creator, pairing.Spec{Audience: pairing.AudienceLive, Label: view(10, 14), Scope: []string{view(6, 9)}},
		pairing.Connection{ServerName: view(10, 14), URL: "http://x", Account: view(6, 9)})
	if err != nil {
		t.Fatal(err)
	}
	copy(buf, strings.Repeat("z", len(buf)))
	got, err := store.Exchange(code.Value, "s")
	if err != nil || got.Account != "acc" || got.ServerName != "name" {
		t.Fatalf("exchange %+v err %v", got, err)
	}
	tok, err := store.Verify(got.Auth.Token)
	if err != nil || tok.Owner != "owner" || tok.Label != "name" || tok.Scope[0] != "acc" {
		t.Fatalf("token %+v err %v", tok, err)
	}
}
