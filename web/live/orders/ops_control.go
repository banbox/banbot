package orders

import (
	"context"
	"slices"
	"strings"

	ctl "github.com/banbox/banbot/biz/control"
	exacct "github.com/banbox/banbot/execution/account"

	"github.com/banbox/banbot/web/live/common"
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
func (h *Orders) ControlOps() []op.Op {
	return slices.Concat(h.remoteControlOps(), []op.Op{
		common.AccountOp(h.Core, op.Meta{Name: "get_job_controls", Path: "/ops", Level: op.Read, Idempotent: true,
			Summary: "Read which strategy jobs the dashboard may control and whether the caller may"},
			func(ctx context.Context, account string, _ struct{}) (*jobControls, error) {
				p, _ := op.PrincipalFrom(ctx)
				return &jobControls{
					CanWrite:     principalIsAdmin(p) && h.Remote.CanOperate(account),
					EntryUntilMS: h.Remote.EntryPauseUntil(account),
					Jobs:         h.Remote.JobControls(account),
				}, nil
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_order_halt", Path: "/order_halt", Level: op.Read, Idempotent: true,
			Summary: "Read the order-rate guard state of the bound execution account"},
			func(ctx context.Context, _ string, _ struct{}) (*orderHaltView, error) {
				dctx, cancel := h.DashboardContext()
				defer cancel()
				halt := h.ReadOrderHalt(dctx, h.DashboardLedgerBinding(false))
				if halt == nil {
					return nil, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
				}
				p, _ := op.PrincipalFrom(ctx)
				return &orderHaltView{OrderHalt: halt, CanReset: principalIsAdmin(p)}, nil
			}),
		common.AccountOp(h.Core, op.Meta{Name: "reset_order_halt", Path: "/order_halt", Method: "POST", Level: op.Trade,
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
				dctx, cancel := h.DashboardContext()
				defer cancel()
				ledger := h.DashboardLedgerBinding(false)
				bound, err := ledger.ResetOrderHalt(dctx, by)
				if !bound {
					return op.Ack{}, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
				}
				if err != nil {
					return op.Ack{}, fiber.NewError(fiber.StatusBadGateway, "order halt reset failed: "+err.Error())
				}
				h.Remote.RecordControlEvent(ctl.RemoteSourceWeb, account, by, "order_halt", "reset")
				return op.Ack{OK: true}, nil
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_open_gate", Path: "/open_gate", Level: op.Read, Idempotent: true,
			Summary: "Read the entry gate of the bound execution account: whether new entries are allowed and every reason they are not"},
			func(ctx context.Context, _ string, _ struct{}) (*exacct.EntryGateStatus, error) {
				dctx, cancel := h.DashboardContext()
				defer cancel()
				gate, ok := h.DashboardLedgerBinding(false).EntryGate(dctx)
				if !ok {
					return nil, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
				}
				return &gate, nil
			}),
		common.AccountWriteOpAny(h.Core, []string{"operate", "trade"}, op.Meta{Name: "set_open_gate", Path: "/open_gate", Method: "POST", Level: op.Operate,
			Summary: "Close or reopen new entries of the bound execution account. Closed: new entries are refused (entries_closed); exits, stop-loss, take-profit and reduce-only orders proceed. The state is stored and survives a restart"},
			func(ctx context.Context, account string, in openGateIn) (*exacct.EntryGateStatus, error) {
				p, _ := op.PrincipalFrom(ctx)
				// the operator name outlives the request (store record, audit ledger)
				by := strings.Clone(p.User)
				if by == "" {
					by = strings.Clone(p.IP)
				}
				if by == "" {
					by = "api"
				}
				dctx, cancel := h.DashboardContext()
				defer cancel()
				gate, bound, err := h.DashboardLedgerBinding(false).SetEntryGate(dctx, !*in.AllowOpen, by, in.Note)
				if !bound {
					return nil, fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
				}
				if err != nil {
					return nil, fiber.NewError(fiber.StatusBadGateway, "open gate change failed: "+err.Error())
				}
				state := "closed"
				if *in.AllowOpen {
					state = "open"
				}
				h.Remote.RecordControlEvent(ctl.RemoteSourceWeb, account, by, "open_gate", state)
				return &gate, nil
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_config_yaml", Path: "/config", Level: op.Read, Idempotent: true, NoStore: true,
			Summary: "Read the desensitized runtime configuration as YAML text"},
			func(context.Context, string, struct{}) (*configYAML, error) {
				data, err := h.ReadConfig()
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
	Jobs         []ctl.RemoteJobControl `json:"jobs"`
}

type orderHaltView struct {
	OrderHalt *OrderHaltStatus `json:"order_halt"`
	CanReset  bool             `json:"can_reset"`
}

type orderHaltIn struct {
	Action string `json:"action" validate:"required,oneof=reset"`
}

type openGateIn struct {
	AllowOpen *bool  `json:"allow_open" validate:"required"`
	Note      string `json:"note,omitempty" validate:"max=200"`
}

type configYAML struct {
	YAML string `json:"yaml"`
}
