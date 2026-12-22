package common

import (
	"context"
	"slices"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// accountOp binds a handler of the account the principal is bound to; it is the single definition behind
// the REST route and the MCP tool of that name. Failures of the shared cores keep their classification
// (liveCoreError), so both entries report the same code.
func AccountOp[In, Out any](h *Core, meta op.Meta, fn func(ctx context.Context, account string, in In) (Out, error)) op.Op {
	bound := op.Operation[*Core, In, Out]{Meta: meta,
		Handle: func(ctx context.Context, _ *Core, in In) (Out, error) {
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
const GatewayReadExposure = op.ExposeLocal | op.ExposeRemote | op.ExposeGateway

// dashboardPrincipal is accountPrincipal for the dashboard routes: the dashboard does not use the MCP
// level of the login, so every authenticated caller may use every level. Write operations then apply the
// per-account roles with requireAccountRole.
func (h *Core) DashboardPrincipal(c *fiber.Ctx) (op.Principal, error) {
	p, err := h.AccountPrincipal(c)
	p.Level = mcp.Trade
	return p, err
}

// requireAccountRole enforces the per-account role of a dashboard write.
// Callers without roles (MCP, whose level was checked by the adapter, and embedding callers that delegate
// authorization) pass.
func (h *Core) requireAccountRole(ctx context.Context, required ...string) error {
	p, ok := op.PrincipalFrom(ctx)
	if !ok || p.Roles == nil {
		return nil
	}
	role := p.Roles[p.Account]
	if strings.EqualFold(role, "admin") {
		return nil
	}
	for _, r := range required {
		if strings.EqualFold(role, r) {
			return nil
		}
	}
	// admin always passes, so it is named once even when it is also the required role
	names := slices.DeleteFunc(slices.Clone(required), func(r string) bool { return strings.EqualFold(r, "admin") })
	names = append(names, "admin")
	return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "role", Reason: strings.Join(names, " or ") + " account role required"}
}

type marketKey struct{}

// marketFrom returns the dashboard market tracker of the request, nil when the server has none.
func MarketFrom(ctx context.Context) *DashboardMarket {
	m, _ := ctx.Value(marketKey{}).(*DashboardMarket)
	return m
}

type marketOp struct {
	op.Op
	market *DashboardMarket
}

func (o marketOp) Call(ctx context.Context, decode func(any) error) (any, error) {
	if o.market != nil && MarketFrom(ctx) == nil {
		ctx = context.WithValue(ctx, marketKey{}, o.market)
	}
	return o.Op.Call(ctx, decode)
}

// withMarket makes the runtime market tracker visible to the handlers of ops.
func WithMarket(market *DashboardMarket, ops ...op.Op) []op.Op {
	out := make([]op.Op, len(ops))
	for i, o := range ops {
		out[i] = marketOp{o, market}
	}
	return out
}

// marketFromRequest copies the tracker the market middleware stored in the request locals into the
// request context, where operations read it.
func MarketFromRequest(c *fiber.Ctx) error {
	if m, _ := c.Locals("dashboardMarket").(*DashboardMarket); m != nil {
		c.SetUserContext(context.WithValue(c.UserContext(), marketKey{}, m))
	}
	return c.Next()
}

type roleOp struct {
	op.Op
	h     *Core
	roles []string
}

// Call checks the per-account role before the input is decoded, so a caller without the role learns nothing
// about the input rules.
func (o roleOp) Call(ctx context.Context, decode func(any) error) (any, error) {
	if err := o.h.requireAccountRole(ctx, o.roles...); err != nil {
		return nil, err
	}
	return o.Op.Call(ctx, decode)
}

// accountWriteOp is accountOp for a write the dashboard guards with a per-account role.
func AccountWriteOp[In, Out any](h *Core, role string, meta op.Meta, fn func(ctx context.Context, account string, in In) (Out, error)) op.Op {
	return roleOp{Op: AccountOp(h, meta, fn), h: h, roles: []string{role}}
}

// AccountWriteOpAny is AccountWriteOp for a write any of the given roles (or admin) may make.
func AccountWriteOpAny[In, Out any](h *Core, roles []string, meta op.Meta, fn func(ctx context.Context, account string, in In) (Out, error)) op.Op {
	return roleOp{Op: AccountOp(h, meta, fn), h: h, roles: roles}
}
