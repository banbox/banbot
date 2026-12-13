package live

import (
	"context"
	"slices"
	"strings"

	"github.com/banbox/banbot/biz"
	ledgerpkg "github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// principalIsAdmin reports whether the caller holds the admin role on its account. A principal without
// roles that names no user is an embedding caller that delegated authorization.
func principalIsAdmin(p op.Principal) bool {
	if p.Roles != nil {
		return strings.EqualFold(p.Roles[p.Account], "admin")
	}
	return p.User == ""
}

// controlOps are the dashboard's operator controls that are not MCP tools: the remote controls, the job
// controls state, the order-rate halt and the runtime configuration dump.
func (h *apiHandlers) controlOps() []op.Op {
	return slices.Concat(h.remoteControlOps(), []op.Op{
		accountOp(h, op.Meta{Name: "get_job_controls", Path: "/ops", Level: op.Read, Idempotent: true,
			Summary: "Read which strategy jobs the dashboard may control and whether the caller may"},
			func(ctx context.Context, account string, _ struct{}) (*jobControls, error) {
				p, _ := op.PrincipalFrom(ctx)
				return &jobControls{
					CanWrite:     principalIsAdmin(p) && h.remote.CanOperate(account),
					EntryUntilMS: h.remote.EntryPauseUntil(account),
					Jobs:         h.remote.JobControls(account),
				}, nil
			}),
		accountOp(h, op.Meta{Name: "get_order_halt", Path: "/order_halt", Level: op.Read, Idempotent: true,
			Summary: "Read the order-rate guard state of the bound execution account"},
			func(ctx context.Context, _ string, _ struct{}) (*orderHaltView, error) {
				dctx, cancel := h.dashboardContext()
				defer cancel()
				halt := h.readOrderHalt(dctx, h.dashboardLedgerBinding(false))
				if halt == nil {
					return nil, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
				}
				p, _ := op.PrincipalFrom(ctx)
				return &orderHaltView{OrderHalt: halt, CanReset: principalIsAdmin(p)}, nil
			}),
		accountOp(h, op.Meta{Name: "reset_order_halt", Path: "/order_halt", Method: "POST", Level: op.Trade,
			Summary: "Clear the order-rate halt of the bound execution account (administrator role)"},
			func(ctx context.Context, account string, in orderHaltIn) (op.Ack, error) {
				p, _ := op.PrincipalFrom(ctx)
				if !principalIsAdmin(p) {
					return op.Ack{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "role", Reason: "administrator role required"}
				}
				// the operator name outlives the request (store record, audit ledger)
				by := strings.Clone(p.User)
				if by == "" {
					by = strings.Clone(p.IP)
				}
				dctx, cancel := h.dashboardContext()
				defer cancel()
				ledger := h.dashboardLedgerBinding(false)
				var err error
				switch {
				case h.deps.SharedExecution != nil:
					err = h.deps.SharedExecution.Service().ResetOrderHalt(dctx, by)
				default:
					hub, ok := ledger.Hub.(interface {
						ResetOrderHalt(context.Context, ledgerpkg.AccountKey, string) error
					})
					if !ok {
						return op.Ack{}, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
					}
					err = hub.ResetOrderHalt(dctx, ledger.Account, by)
				}
				if err != nil {
					return op.Ack{}, fiber.NewError(fiber.StatusBadGateway, "order halt reset failed: "+err.Error())
				}
				h.remote.RecordControlEvent(account, by, "order_halt", "reset")
				return op.Ack{OK: true}, nil
			}),
		accountOp(h, op.Meta{Name: "get_config_yaml", Path: "/config", Level: op.Read, Idempotent: true, NoStore: true,
			Summary: "Read the desensitized runtime configuration as YAML text"},
			func(context.Context, string, struct{}) (*configYAML, error) {
				data, err := h.readConfig()
				if err != nil {
					return nil, err
				}
				return &configYAML{YAML: string(data)}, nil
			}),
	})
}

type jobControls struct {
	CanWrite     bool                   `json:"can_write"`
	EntryUntilMS int64                  `json:"entry_until_ms"`
	Jobs         []biz.RemoteJobControl `json:"jobs"`
}

type orderHaltView struct {
	OrderHalt *orderHaltStatus `json:"order_halt"`
	CanReset  bool             `json:"can_reset"`
}

type orderHaltIn struct {
	Action string `json:"action" validate:"required,oneof=reset"`
}

type configYAML struct {
	YAML string `json:"yaml"`
}
