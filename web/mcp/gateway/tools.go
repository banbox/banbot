package gateway

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/banbox/banbot/web/mcp"
)

var snapshotTools = []struct{ name, description string }{
	{"get_bot_info", "Read process and account entry status"},
	{"get_balance", "Read a robot's account balance snapshot"},
	{"list_strat_jobs", "List strategy tasks for an account"},
	{"get_exec_status", "Read execution status for an account"},
	{"get_risk_summary", "Read risk and exposure for an account"},
}

const listOrders = "list_orders"
const getPerformance = "get_performance"

// MaxPerformanceWindow also bounds reads at each robot's gateway endpoint.
const MaxPerformanceWindow = 31 * 24 * time.Hour
const MaxPerformanceRows = 5000

func PerformanceRowLimitError() *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "read_limit", Field: "range",
		Reason: "performance history exceeds the row limit; narrow the time window or filter by pair"}
}

// AccountReads lists the account reads a robot offers to the gateway.
func AccountReads() []string {
	names := []string{listOrders, getPerformance}
	for _, tool := range snapshotTools {
		names = append(names, tool.name)
	}
	return names
}

// IsAccountRead reports whether the gateway offers name as an account read. Robots decide the same
// question from the Exposure of their registry, which AccountReads seeds.
func IsAccountRead(name string) bool {
	return name == listOrders || name == getPerformance || slices.ContainsFunc(snapshotTools, func(tool struct{ name, description string }) bool {
		return name == tool.name
	})
}

type targetArgs struct {
	Node    string `json:"node" jsonschema:"Node ID taken from list_nodes"`
	Account string `json:"account" jsonschema:"Exact account name authorized on the node"`
}

type orderFilters struct {
	Status   string `json:"status,omitempty" jsonschema:"all, active, or closed"`
	Symbol   string `json:"symbol,omitempty"`
	Strategy string `json:"strategy,omitempty"`
	BeforeID int    `json:"before_id,omitempty" jsonschema:"Exclusive cursor from the previous page"`
	Limit    int    `json:"limit,omitempty" jsonschema:"Maximum rows, bounded by the node's max_page_size"`
}

type orderArgs struct {
	targetArgs
	orderFilters
}

type performanceFilters struct {
	GroupBy  string   `json:"group_by" jsonschema:"symbol, month, week, or day"`
	Pairs    []string `json:"pairs,omitempty"`
	StartMS  int64    `json:"start_ms"`
	EndMS    int64    `json:"end_ms"`
	Timezone string   `json:"timezone,omitempty"`
}

type performanceArgs struct {
	targetArgs
	performanceFilters
}

func registerTools(g *Gateway, r *mcp.Registry) {
	for _, tool := range snapshotTools {
		mcp.Register(r, tool.name, tool.description, mcp.Read, func(ctx context.Context, args targetArgs, _ *mcp.Source) (any, error) {
			n, token, err := g.authorize(ctx, args)
			if err != nil {
				return nil, err
			}
			return n.read(ctx, token, args.Account, tool.name, json.RawMessage("{}"))
		})
	}
	mcp.Register(r, listOrders, "List account orders by descending ID with cursor pagination", mcp.Read, g.orders)
	mcp.Register(r, getPerformance, "Read grouped closed-order performance over a window of at most 31 days", mcp.Read, g.performance)
}

func (g *Gateway) authorize(ctx context.Context, target targetArgs) (*node, tokenRecord, error) {
	token, _ := ctx.Value(principalKey{}).(tokenRecord)
	if !ValidIdentity(target.Node) || !slices.Contains(token.Grants[target.Node], target.Account) {
		return nil, tokenRecord{}, toolError("authorization", "target", "node or account is not authorized")
	}
	n, _ := g.target(target.Node)
	if n == nil {
		if g.nodeAuth == nil {
			return nil, tokenRecord{}, toolError("authorization", "target", "node or account is not authorized")
		}
		return nil, tokenRecord{}, offlineError()
	}
	if n.link != nil && !slices.Contains(n.link.accounts, target.Account) {
		return nil, tokenRecord{}, toolError("authorization", "target", "node or account is not authorized")
	}
	return n, token, nil
}

func (g *Gateway) orders(ctx context.Context, args orderArgs, source *mcp.Source) (any, error) {
	n, token, err := g.authorize(ctx, args.targetArgs)
	if err != nil {
		return nil, err
	}
	if args.BeforeID < 0 || args.Limit < 0 || args.Limit > n.pageSize {
		return nil, toolError("validation", "pagination", "invalid order cursor or limit exceeds node page size")
	}
	if args.Limit == 0 {
		args.Limit = min(50, n.pageSize)
	}
	raw, err := json.Marshal(args.orderFilters)
	if err != nil {
		return nil, toolError("validation", "arguments", "invalid order filters")
	}
	result, err := n.read(ctx, token, args.Account, listOrders, raw)
	if err != nil {
		return nil, err
	}
	if result.nextOrderID != nil {
		source.NextCursor = *result.nextOrderID
	}
	return result, nil
}

func (g *Gateway) performance(ctx context.Context, args performanceArgs, _ *mcp.Source) (any, error) {
	n, token, err := g.authorize(ctx, args.targetArgs)
	if err != nil {
		return nil, err
	}
	if args.StartMS <= 0 || args.EndMS <= args.StartMS || args.EndMS-args.StartMS > MaxPerformanceWindow.Milliseconds() || len(args.Pairs) > 100 {
		return nil, toolError("validation", "range", "provide a positive time window of up to 31 days and at most 100 pairs")
	}
	raw, err := json.Marshal(args.performanceFilters)
	if err != nil {
		return nil, toolError("validation", "arguments", "invalid performance filters")
	}
	return n.read(ctx, token, args.Account, getPerformance, raw)
}
