package mcp

import (
	"context"
	"strings"
	"unicode"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxCallerName = 64

// Caller names the client behind a tool call, for people to read. It grants nothing.
type Caller struct {
	Name string
	// Verified means Name is the label of the API key; otherwise the client reported it about itself.
	Verified bool
}

type callerKey struct{}

// WithCaller attaches the caller to the context of a tool call.
func WithCaller(ctx context.Context, c Caller) context.Context {
	return context.WithValue(ctx, callerKey{}, c)
}

// CallerFrom returns the caller of a tool call; the zero value when unknown.
func CallerFrom(ctx context.Context) Caller {
	c, _ := ctx.Value(callerKey{}).(Caller)
	return c
}

// SetKeyLabels names the callers that present an API key, on transports built afterwards. label is asked
// only about requests the transport has already authenticated.
func (r *Registry) SetKeyLabels(label func(secret string) (string, bool)) { r.keyLabel = label }

func (r *Registry) callerOf(req *protocol.CallToolRequest) Caller {
	if r.keyLabel != nil && req.Extra != nil {
		if secret, ok := apiKeyBearer(req.Extra.Header); ok {
			if label, ok := r.keyLabel(secret); ok {
				return Caller{Name: displayName(label), Verified: true}
			}
		}
	}
	if req.Session != nil {
		if p := req.Session.InitializeParams(); p != nil && p.ClientInfo != nil {
			return Caller{Name: displayName(p.ClientInfo.Name)}
		}
	}
	return Caller{}
}

// PlainText drops control and invisible formatting characters (bidirectional overrides among them) from text
// an AI client wrote for a person to read; line breaks and tabs become spaces.
func PlainText(text string) string {
	return strings.TrimSpace(strings.Map(func(r rune) rune {
		switch {
		case r == '\n' || r == '\t' || r == '\r' || unicode.Is(unicode.Zl, r) || unicode.Is(unicode.Zp, r):
			return ' '
		case unicode.IsControl(r) || unicode.Is(unicode.Cf, r):
			return -1
		}
		return r
	}, text))
}

// displayName drops control and invisible formatting characters and bounds the length.
func displayName(name string) string {
	name = strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, name))
	if runes := []rune(name); len(runes) > maxCallerName {
		name = string(runes[:maxCallerName])
	}
	return name
}
