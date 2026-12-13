// Package access serves the research API keys of the Web UI: single-use pairing codes, the key list and
// revocation. Only a person using the Web UI reaches them; no MCP tool maps to them.
package access

import (
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/workspace/setup"
)

// Keys manages the research API keys of one data directory.
type Keys struct {
	Service func() *connect.Service
	// MCPURL is the MCP HTTP endpoint; empty when MCP HTTP is off.
	MCPURL string
}

// TokensOut lists the research API keys with what a client needs to connect.
type TokensOut struct {
	Tokens  []pairing.View `json:"tokens"`
	MCPURL  string         `json:"mcp_url"`
	Clients []string       `json:"clients"`
}

// RevokeIn names the key to revoke.
type RevokeIn struct {
	ID string `json:"id" validate:"required"`
}

func creator() pairing.Creator {
	return pairing.Creator{Name: "web-ui", Human: true, MaxLevel: pairing.LevelOperate}
}

// Code issues a single-use pairing code for an MCP client.
func (k Keys) Code(req pairing.CodeRequest) (pairing.CodeResponse, error) {
	if k.MCPURL == "" {
		return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict",
			Reason: "MCP HTTP is not enabled; start the web server without --mcp=false"}
	}
	return k.Service().Code(connect.Issue{
		Audience: pairing.AudienceResearch, Creator: creator(), Request: req,
		ServerName: pairing.EntryName(pairing.AudienceResearch, ""), URL: k.MCPURL,
		DefaultLabel: "research", ExchangeBase: connect.OriginOf(k.MCPURL),
	})
}

// Tokens lists the research API keys.
func (k Keys) Tokens() (TokensOut, error) {
	tokens, err := k.Service().Tokens(pairing.AudienceResearch, "")
	return TokensOut{Tokens: tokens, MCPURL: k.MCPURL, Clients: pairing.Clients}, err
}

// Revoke revokes one research API key.
func (k Keys) Revoke(in RevokeIn) (setup.OKOut, error) {
	return setup.OKOut{OK: true}, k.Service().Revoke(creator(), pairing.AudienceResearch, "", in.ID)
}
