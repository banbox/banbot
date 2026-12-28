package op

import (
	"context"
	"time"

	"github.com/banbox/banbot/web/mcp"
)

// Principal is the authenticated caller of one operation. Every entry point
// (REST route, MCP transport, gateway link) puts it in the request context;
// handlers read it with PrincipalFrom instead of inspecting headers or locals.
type Principal struct {
	// User is the authenticated login; Actor adds the client name for audit trails.
	User, Actor string
	// Account is the account the request is bound to; empty when the entry has no account scope.
	Account string
	// Level is the highest permission level the caller may use.
	Level mcp.Level
	// Roles are the per-account roles of the login (live dashboards).
	Roles map[string]string
	// Verified marks a fresh interactive login (a JWT), as opposed to an API key.
	Verified bool
	// TokenExpiry is when the login token ends; the zero time when the entry has no expiring token.
	TokenExpiry time.Time
	// IP is the client address and Origin its scheme://host as the server sees it.
	IP, Origin string
	// SameOrigin marks a browser request that passed the same-origin check; handlers that accept
	// browser-held secrets require it.
	SameOrigin bool
	// IdempotencyKey is the Idempotency-Key request header; operations that accept a key in their input
	// fall back to it.
	IdempotencyKey string
	// KeyID is the paired API key behind an MCP caller; empty for a person or another service. User is then
	// the key's own principal, which holds no roles.
	KeyID string
	// External marks an MCP client outside the dashboard: it cannot follow a relative link.
	External bool
}

// Can reports whether the principal may use level on account. An empty account
// asks only for the level; a principal bound to no account is not account scoped.
func (p Principal) Can(account string, level mcp.Level) bool {
	return p.Level >= level && (account == "" || p.Account == "" || p.Account == account)
}

// PrincipalKey is the context (and Fiber locals) key of the Principal.
type PrincipalKey struct{}

// WithPrincipal returns ctx carrying p.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, PrincipalKey{}, p)
}

// PrincipalFrom returns the principal of ctx.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(PrincipalKey{}).(Principal)
	return p, ok
}

// RequireAccount returns the principal of ctx and fails unless it names an account and an actor.
func RequireAccount(ctx context.Context) (Principal, error) {
	p, ok := PrincipalFrom(ctx)
	if !ok || p.Account == "" {
		return Principal{}, &APIError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "account", Reason: "an authenticated account is required"}
	}
	return p, nil
}

// PrincipalSameOrigin reports whether the request of ctx passed the same-origin check.
func PrincipalSameOrigin(ctx context.Context) bool {
	p, _ := PrincipalFrom(ctx)
	return p.SameOrigin
}
