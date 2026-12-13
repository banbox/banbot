package deploy

import (
	"context"

	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// ConnectService opens (once) the token service of this data directory.
func (s *Handlers) ConnectService() *connect.Service {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.connect == nil {
		s.lazy.connect = connect.New(s.DataDir)
	}
	return s.lazy.connect
}

func (s *Handlers) RegConnectAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{s.CheckAgentLocalRequest}}, s.ConnectOps()...)
}

// ConnectOps are the Web UI routes of the research API keys. Only a person using the Web UI reaches
// them: they sit behind the Web login (or the loopback same-origin check) and no MCP tool maps to them.
func (s *Handlers) ConnectOps() []op.Op {
	return []op.Op{
		common.Bind(s, op.Meta{Name: "create_connect_code", Summary: "Create a single-use pairing code for an MCP client", Method: "POST",
			Path: "/connect/code", Level: op.Read, NoStore: true},
			func(_ context.Context, req pairing.CodeRequest) (pairing.CodeResponse, error) {
				if s.McpURL == "" {
					return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict",
						Reason: "MCP HTTP is not enabled; start the web server without --mcp=false"}
				}
				return s.ConnectService().Code(connect.Issue{
					Audience: pairing.AudienceResearch, Creator: researchCreator(), Request: req,
					ServerName: pairing.EntryName(pairing.AudienceResearch, ""), URL: s.McpURL,
					DefaultLabel: "research", ExchangeBase: connect.OriginOf(s.McpURL),
				})
			}),
		common.Bind(s, op.Meta{Name: "list_connect_tokens", Summary: "List the research API keys", Path: "/connect/tokens", Level: op.Read, NoStore: true, Idempotent: true},
			func(context.Context, struct{}) (connectTokensOut, error) {
				tokens, err := s.ConnectService().Tokens(pairing.AudienceResearch, "")
				return connectTokensOut{Tokens: tokens, MCPURL: s.McpURL, Clients: pairing.Clients}, err
			}),
		common.Bind(s, op.Meta{Name: "revoke_connect_token", Summary: "Revoke a research API key", Method: "POST", Path: "/connect/revoke", Level: op.Read},
			func(_ context.Context, in connectRevokeIn) (okOut, error) {
				return okOut{OK: true}, s.ConnectService().Revoke(researchCreator(), pairing.AudienceResearch, "", in.ID)
			}),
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
