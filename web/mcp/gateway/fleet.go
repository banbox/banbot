package gateway

import (
	"context"
	"encoding/json"
	"errors"

	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

const fleetFanout = 8

type fleetArgs struct {
	Nodes []string `json:"nodes,omitempty" jsonschema:"Optional subset of node IDs from list_nodes; default every authorized node"`
}

type fleetOrderArgs struct {
	fleetArgs
	Status string `json:"status,omitempty" jsonschema:"all, active, or closed"`
	Limit  int    `json:"limit,omitempty" jsonschema:"Rows per node, at most 50"`
}

type fleetItem struct {
	Node     string         `json:"node"`
	Account  string         `json:"account"`
	Label    string         `json:"label"`
	Online   bool           `json:"online"`
	LastSeen *time.Time     `json:"last_seen"`
	DataAt   *time.Time     `json:"data_at,omitempty"`
	Data     any            `json:"data,omitempty"`
	Error    *mcp.ToolError `json:"error,omitempty"`
}

type fleetResult struct {
	Partial bool        `json:"partial"`
	Nodes   []fleetItem `json:"nodes"`
}

func registerFleetTools(g *Gateway, r *mcp.Registry) {
	ops := []op.Op{
		fleetOp[fleetArgs](g, "get_fleet_overview", "Read online state, balance and risk of every authorized robot at once. Failed or offline nodes appear with an error and partial=true. Node IDs come from list_nodes.",
			func(ctx context.Context, g *Gateway, a fleetArgs) (any, error) {
				return g.fanOut(ctx, a.Nodes, func(ctx context.Context, n *node, token tokenRecord, account string, item *fleetItem) error {
					balance, err := n.read(ctx, token, account, "get_balance", json.RawMessage("{}"))
					if err != nil {
						return err
					}
					risk, err := n.read(ctx, token, account, "get_risk_summary", json.RawMessage("{}"))
					if err != nil {
						return err
					}
					item.DataAt = balance.DataAt
					item.Data = map[string]any{"balance": balance.Data, "risk": risk.Data}
					return nil
				})
			}),
		fleetOp[fleetArgs](g, "get_fleet_risk", "Read the risk and exposure summary of every authorized robot. Failed or offline nodes appear with an error and partial=true.",
			func(ctx context.Context, g *Gateway, a fleetArgs) (any, error) {
				return g.fanOut(ctx, a.Nodes, func(ctx context.Context, n *node, token tokenRecord, account string, item *fleetItem) error {
					risk, err := n.read(ctx, token, account, "get_risk_summary", json.RawMessage("{}"))
					if err != nil {
						return err
					}
					item.DataAt, item.Data = risk.DataAt, risk.Data
					return nil
				})
			}),
		fleetOp[fleetOrderArgs](g, "list_fleet_orders", "List the most recent orders of every authorized robot, newest first, without cursors. Use list_orders with a node for paging.",
			func(ctx context.Context, g *Gateway, a fleetOrderArgs) (any, error) {
				if a.Limit < 0 || a.Limit > 50 {
					return nil, toolError("validation", "limit", "limit must be 1 to 50")
				}
				return g.fanOut(ctx, a.Nodes, func(ctx context.Context, n *node, token tokenRecord, account string, item *fleetItem) error {
					limit := a.Limit
					if limit == 0 {
						limit = min(20, n.pageSize)
					}
					raw, err := json.Marshal(orderFilters{Status: a.Status, Limit: min(limit, n.pageSize)})
					if err != nil {
						return toolError("validation", "arguments", "invalid order filters")
					}
					orders, err := n.read(ctx, token, account, listOrders, raw)
					if err != nil {
						return err
					}
					item.DataAt, item.Data = orders.DataAt, orders.Data
					return nil
				})
			}),
	}
	op.MCP(r, ops...)
}

// fleetOp is a read-only fleet operation over the gateway.
func fleetOp[In any](g *Gateway, name, summary string, handle func(context.Context, *Gateway, In) (any, error)) op.Op {
	return op.Operation[*Gateway, In, any]{Meta: op.Meta{Name: name, Level: mcp.Read, Summary: summary}, Handle: handle}.Bind(g)
}

// fanOut runs fn for every authorized (node, account) in parallel. Each call still takes the
// node's own concurrency slots, so a busy node reports an error instead of queueing.
func (g *Gateway) fanOut(ctx context.Context, subset []string, fn func(context.Context, *node, tokenRecord, string, *fleetItem) error) (any, error) {
	token, _ := ctx.Value(principalKey{}).(tokenRecord)
	if len(subset) > 32 {
		return nil, toolError("validation", "nodes", "at most 32 nodes")
	}
	ids := make([]string, 0, len(token.Grants))
	for id := range token.Grants {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range subset {
		if _, ok := token.Grants[id]; !ok {
			return nil, toolError("authorization", "nodes", "node is not authorized")
		}
	}
	type job struct{ id, account string }
	var jobs []job
	for _, id := range ids {
		if len(subset) > 0 && !slices.Contains(subset, id) {
			continue
		}
		accounts := slices.Clone(token.Grants[id])
		slices.Sort(accounts)
		for _, account := range slices.Compact(accounts) {
			jobs = append(jobs, job{id, account})
		}
	}
	items := make([]fleetItem, len(jobs))
	sem := make(chan struct{}, fleetFanout)
	var wg sync.WaitGroup
	for i, j := range jobs {
		wg.Add(1)
		goroutine.Go(ctx, "gateway.Gateway.fanOut", func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
			}
			item := fleetItem{Node: j.id, Account: j.account}
			n, _ := g.target(j.id)
			switch {
			case n == nil && (g.nodeAuth == nil || g.nodes[j.id] != nil):
				item.Error = toolError("authorization", "target", "node is not available")
			case n == nil:
				item.Error = offlineError()
				g.mu.Lock()
				if m, ok := g.memo[j.id]; ok {
					seen := m.lastSeen
					item.Label, item.LastSeen = m.label, &seen
				}
				g.mu.Unlock()
			case n.link != nil && !slices.Contains(n.link.accounts, j.account):
				item.Error = toolError("authorization", "target", "node or account is not authorized")
			default:
				item.Online, item.Label = true, n.label
				if ms := n.lastOK.Load(); ms > 0 {
					seen := time.UnixMilli(ms).UTC()
					item.LastSeen = &seen
				}
				if err := fn(ctx, n, token, j.account, &item); err != nil {
					var te *mcp.ToolError
					if !errors.As(err, &te) {
						te = unavailable()
					}
					item.Error, item.Data = te, nil
				}
				if ms := n.lastOK.Load(); ms > 0 {
					seen := time.UnixMilli(ms).UTC()
					item.LastSeen = &seen
				}
			}
			items[i] = item
		})
	}
	wg.Wait()
	result := fleetResult{Nodes: items}
	if result.Nodes == nil {
		result.Nodes = []fleetItem{}
	}
	for _, item := range items {
		if item.Error != nil {
			result.Partial = true
		}
	}
	return result, nil
}
