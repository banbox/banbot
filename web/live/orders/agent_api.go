package orders

import (
	"context"

	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/op"
)

type agentOrderIn struct {
	ID int `json:"id" query:"id" validate:"required,gt=0,lt=9223372036854775807"`
}

// agentOrderOp reads one bot order for the agent page.
func (h *Orders) AgentOrderOp() op.Op {
	return op.Operation[*Orders, agentOrderIn, *portfolio.BotOrder]{
		Meta: op.Meta{Name: "get_agent_order", Summary: "Read one bot order for the agent page", Path: "/agent/order", Level: op.Read, Idempotent: true},
		Handle: func(ctx context.Context, h *Orders, in agentOrderIn) (*portfolio.BotOrder, error) {
			p, err := op.RequireAccount(ctx)
			if err != nil {
				return nil, err
			}
			return h.ReadOrderDetail(ctx, p.Account, in.ID)
		},
	}.Bind(h)
}
