package dev

import (
	"context"
	"net/http"

	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// connectService opens (once) the token service of this data directory.
func (s *DevServer) connectService() *connect.Service {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.connect == nil {
		s.lazy.connect = connect.New(s.DataDir)
	}
	return s.lazy.connect
}

func (s *DevServer) connectStore() (*pairing.Store, error) { return s.connectService().Store() }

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
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{s.checkAgentLocalRequest}}, s.connectOps()...)
}

// connectOps are the Web UI routes of the research API keys. Only a person using the Web UI reaches
// them: they sit behind the Web login (or the loopback same-origin check) and no MCP tool maps to them.
func (s *DevServer) connectOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, pairing.CodeRequest, pairing.CodeResponse]{
			Meta: op.Meta{Name: "create_connect_code", Summary: "Create a single-use pairing code for an MCP client", Method: "POST",
				Path: "/connect/code", Level: op.Read, NoStore: true},
			Handle: func(_ context.Context, s *DevServer, req pairing.CodeRequest) (pairing.CodeResponse, error) {
				if s.mcpURL == "" {
					return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict",
						Reason: "MCP HTTP is not enabled; start the web server without --mcp=false"}
				}
				return s.connectService().Code(connect.Issue{
					Audience: pairing.AudienceResearch, Creator: researchCreator(), Request: req,
					ServerName: pairing.EntryName(pairing.AudienceResearch, ""), URL: s.mcpURL,
					DefaultLabel: "research", ExchangeBase: connect.OriginOf(s.mcpURL),
				})
			},
		}.Bind(s),
		op.Operation[*DevServer, struct{}, connectTokensOut]{
			Meta: op.Meta{Name: "list_connect_tokens", Summary: "List the research API keys", Path: "/connect/tokens", Level: op.Read, NoStore: true, Idempotent: true},
			Handle: func(_ context.Context, s *DevServer, _ struct{}) (connectTokensOut, error) {
				tokens, err := s.connectService().Tokens(pairing.AudienceResearch, "")
				return connectTokensOut{Tokens: tokens, MCPURL: s.mcpURL, Clients: pairing.Clients}, err
			},
		}.Bind(s),
		op.Operation[*DevServer, connectRevokeIn, okOut]{
			Meta: op.Meta{Name: "revoke_connect_token", Summary: "Revoke a research API key", Method: "POST", Path: "/connect/revoke", Level: op.Read},
			Handle: func(_ context.Context, s *DevServer, in connectRevokeIn) (okOut, error) {
				return okOut{OK: true}, s.connectService().Revoke(researchCreator(), pairing.AudienceResearch, "", in.ID)
			},
		}.Bind(s),
	}
}

type connectTokensOut struct {
	Tokens  []pairing.View `json:"tokens"`
	MCPURL  string         `json:"mcp_url"`
	Clients []string       `json:"clients"`
}

type connectRevokeIn struct {
	ID string `json:"id" validate:"required"`
}

type okOut struct {
	OK bool `json:"ok"`
}

func researchCreator() pairing.Creator {
	return pairing.Creator{Name: "web-ui", Human: true, MaxLevel: pairing.LevelOperate}
}
