package dev

import (
	"encoding/json"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/gofiber/fiber/v2"
)

var connectStores sync.Map // data dir -> *pairing.Store

// ConnectStorePath is where research API-key tokens live under a data dir.
func ConnectStorePath(dataDir string) string { return filepath.Join(dataDir, "mcp", "tokens.json") }

// connectStore opens (once) the token store of this data directory.
func (s *DevServer) connectStore() (*pairing.Store, error) {
	dir := s.DataDir()
	if dir == "" {
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "data directory is not available")
	}
	if v, ok := connectStores.Load(dir); ok {
		return v.(*pairing.Store), nil
	}
	store, err := pairing.OpenStore(ConnectStorePath(dir), pairing.Policy{})
	if err != nil {
		return nil, fiber.NewError(fiber.StatusInternalServerError, "token store is unavailable")
	}
	v, _ := connectStores.LoadOrStore(dir, store)
	return v.(*pairing.Store), nil
}

// mcpTokenVerifier lets the MCP HTTP listener accept research API keys.
func (s *DevServer) mcpTokenVerifier() mcp.TokenVerifier {
	return func(secret string) (mcp.Level, bool) {
		store, err := s.connectStore()
		if err != nil {
			return mcp.Read, false
		}
		tok, err := store.Verify(secret)
		if err != nil || tok.Audience != pairing.AudienceResearch {
			return mcp.Read, false
		}
		if tok.Level >= pairing.LevelOperate {
			return mcp.Run, true
		}
		return mcp.Read, true
	}
}

// withConnectExchange mounts POST /api/connect/exchange next to the MCP
// endpoint. The exchange is unauthenticated by design: the pairing code is the
// credential, single use, fifteen minutes, rate limited per source.
func (s *DevServer) withConnectExchange(next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("/api/connect/exchange", func(w http.ResponseWriter, r *http.Request) {
		store, err := s.connectStore()
		if err != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		store.ExchangeHandler().ServeHTTP(w, r)
	})
	return mux
}

func (s *DevServer) regConnectAPI(api fiber.Router) {
	api.Post("/connect/code", s.checkAgentLocalRequest, s.postConnectCode)
	api.Get("/connect/tokens", s.checkAgentLocalRequest, s.getConnectTokens)
	api.Post("/connect/revoke", s.checkAgentLocalRequest, s.postConnectRevoke)
}

// Only a person using the Web UI reaches these handlers: they sit behind the
// Web login (or loopback same-origin check), and no MCP tool maps to them.
func researchCreator() pairing.Creator {
	return pairing.Creator{Name: "web-ui", Human: true, MaxLevel: pairing.LevelOperate}
}

func (s *DevServer) postConnectCode(c *fiber.Ctx) error {
	if s.mcpURL == "" {
		return fiber.NewError(fiber.StatusConflict, "MCP HTTP is not enabled; start the web server without --mcp=false")
	}
	var req pairing.CodeRequest
	if json.Unmarshal(c.Body(), &req) != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid request")
	}
	level, client, ttl, err := req.Resolve()
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	store, err := s.connectStore()
	if err != nil {
		return err
	}
	name := pairing.EntryName(pairing.AudienceResearch, "")
	label := req.Label
	if label == "" {
		label = pairing.ClientTitle(client) + " research"
	}
	code, err := store.NewCode(researchCreator(),
		pairing.Spec{Label: label, Level: level, Audience: pairing.AudienceResearch, TTL: ttl},
		pairing.Connection{ServerName: name, URL: s.mcpURL})
	if err != nil {
		return fiber.NewError(pairing.HTTPStatus(err), err.Error())
	}
	exchange := s.mcpURL
	if u, perr := url.Parse(s.mcpURL); perr == nil {
		exchange = u.Scheme + "://" + u.Host
	}
	tokenTTL, _ := store.Policy().TTL(level, ttl)
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(pairing.CodeResponse{Code: code.Value, ExpiresAt: code.ExpiresAt, TokenTTLSeconds: int64(tokenTTL.Seconds()),
		Level: level.String(), Role: pairing.AudienceResearch, Client: client, ServerName: name, URL: s.mcpURL,
		Prompt: pairing.BuildPrompt(pairing.PromptSpec{Lang: req.Lang, Role: pairing.AudienceResearch, ServerName: name,
			URL: s.mcpURL, Code: code.Value, Client: client, Level: level, ExpiresAt: code.ExpiresAt, ExchangeBase: exchange})})
}

func (s *DevServer) getConnectTokens(c *fiber.Ctx) error {
	store, err := s.connectStore()
	if err != nil {
		return err
	}
	views, err := store.List()
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "token store is unavailable")
	}
	out := views[:0:0]
	for _, v := range views {
		if v.Audience == pairing.AudienceResearch {
			out = append(out, v)
		}
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(fiber.Map{"tokens": out, "mcp_url": s.mcpURL, "clients": pairing.Clients})
}

func (s *DevServer) postConnectRevoke(c *fiber.Ctx) error {
	var req struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(c.Body(), &req) != nil || strings.TrimSpace(req.ID) == "" {
		return fiber.NewError(fiber.StatusBadRequest, "id is required")
	}
	store, err := s.connectStore()
	if err != nil {
		return err
	}
	if err := store.Revoke(researchCreator(), req.ID); err != nil {
		return fiber.NewError(pairing.HTTPStatus(err), err.Error())
	}
	return c.JSON(fiber.Map{"ok": true})
}
