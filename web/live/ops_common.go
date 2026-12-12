package live

import (
	"context"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// accountOp binds a handler of the account the principal is bound to; it is the single definition behind
// the REST route and the MCP tool of that name. Failures of the shared cores keep their classification
// (liveCoreError), so both entries report the same code.
func accountOp[In, Out any](h *apiHandlers, meta op.Meta, fn func(ctx context.Context, account string, in In) (Out, error)) op.Op {
	bound := op.Operation[*apiHandlers, In, Out]{Meta: meta,
		Handle: func(ctx context.Context, _ *apiHandlers, in In) (Out, error) {
			p, err := op.RequireAccount(ctx)
			if err != nil {
				var zero Out
				return zero, err
			}
			out, err := fn(ctx, p.Account, in)
			if err != nil {
				var zero Out
				return zero, liveCoreError(err)
			}
			return out, nil
		}}.Bind(h)
	return bound
}

// gatewayReadExposure is the exposure of a read the fleet gateway may forward.
const gatewayReadExposure = op.ExposeLocal | op.ExposeRemote | op.ExposeGateway

// dashboardPrincipal is accountPrincipal for the dashboard routes: the dashboard does not use the MCP
// level of the login, so every authenticated caller may use every level. Write operations then apply the
// per-account roles with requireAccountRole.
func (h *apiHandlers) dashboardPrincipal(c *fiber.Ctx) (op.Principal, error) {
	p, err := h.accountPrincipal(c)
	p.Level = mcp.Trade
	return p, err
}

// requireAccountRole enforces the per-account role of a dashboard write when the server enforces roles.
// Callers without roles (MCP, whose level was checked by the adapter, and embedding callers that delegate
// authorization) pass.
func (h *apiHandlers) requireAccountRole(ctx context.Context, required string) error {
	cfg := h.configView()
	if cfg == nil || cfg.APIServer == nil || !cfg.APIServer.EnforceLegacyWriteRoles {
		return nil
	}
	p, ok := op.PrincipalFrom(ctx)
	if !ok || p.Roles == nil {
		return nil
	}
	role := p.Roles[p.Account]
	if !strings.EqualFold(role, "admin") && !strings.EqualFold(role, required) {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "role", Reason: required + " or admin account role required"}
	}
	return nil
}

type marketKey struct{}

// marketFrom returns the dashboard market tracker of the request, nil when the server has none.
func marketFrom(ctx context.Context) *dashboardMarket {
	m, _ := ctx.Value(marketKey{}).(*dashboardMarket)
	return m
}

type marketOp struct {
	op.Op
	market *dashboardMarket
}

func (o marketOp) Call(ctx context.Context, decode func(any) error) (any, error) {
	if o.market != nil && marketFrom(ctx) == nil {
		ctx = context.WithValue(ctx, marketKey{}, o.market)
	}
	return o.Op.Call(ctx, decode)
}

// withMarket makes the runtime market tracker visible to the handlers of ops.
func withMarket(market *dashboardMarket, ops ...op.Op) []op.Op {
	out := make([]op.Op, len(ops))
	for i, o := range ops {
		out[i] = marketOp{o, market}
	}
	return out
}

// marketFromRequest copies the tracker the market middleware stored in the request locals into the
// request context, where operations read it.
func marketFromRequest(c *fiber.Ctx) error {
	if m, _ := c.Locals("dashboardMarket").(*dashboardMarket); m != nil {
		c.SetUserContext(context.WithValue(c.UserContext(), marketKey{}, m))
	}
	return c.Next()
}

type roleOp struct {
	op.Op
	h    *apiHandlers
	role string
}

// Call checks the per-account role before the input is decoded, so a caller without the role learns nothing
// about the input rules.
func (o roleOp) Call(ctx context.Context, decode func(any) error) (any, error) {
	if err := o.h.requireAccountRole(ctx, o.role); err != nil {
		return nil, err
	}
	return o.Op.Call(ctx, decode)
}

// accountWriteOp is accountOp for a write the dashboard guards with a per-account role.
func accountWriteOp[In, Out any](h *apiHandlers, role string, meta op.Meta, fn func(ctx context.Context, account string, in In) (Out, error)) op.Op {
	return roleOp{Op: accountOp(h, meta, fn), h: h, role: role}
}
