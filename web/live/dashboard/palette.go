package dashboard

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

const PaletteLimit = 24

type PaletteItem = base.PaletteItem

// searchPalette answers the palette of the principal's account. Only a freshly verified login may use it.
func (h *Dashboard) searchPalette(ctx context.Context, _ *Dashboard, query string) (base.PaletteOut, error) {
	p, _ := op.PrincipalFrom(ctx)
	if !p.Verified || p.User == "" {
		return base.PaletteOut{}, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authorization", Reason: "a fresh login is required"}
	}
	if p.Roles == nil {
		return base.PaletteOut{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "no account is granted to this login"}
	}
	account := p.Account
	privatePages := h.RunEnv() != core.RunEnvDryRun && !h.PrivateDataUnavailable(ctx)
	if privatePages && !h.DashboardLedgerBinding(false).HasOwner() {
		privatePages = !h.UnboundAccount(account)
	}
	return base.PaletteOut{
		Data:         h.paletteItems(account, query),
		Capabilities: &base.PaletteCapabilities{Logs: true, Config: true, Rebate: privatePages, Tools: privatePages},
	}, nil
}

func (h *Dashboard) paletteItems(account, query string) []PaletteItem {
	items := make([]PaletteItem, 0, PaletteLimit)
	if strings.Contains(strings.ToLower(account), query) {
		items = append(items, PaletteItem{Kind: "account", Label: account})
	}
	if query == "" {
		return items
	}

	jobs := h.Jobs(account)
	symbols := make(map[string]struct{})
	for environment, members := range jobs {
		separator := strings.LastIndexByte(environment, '_')
		if separator <= 0 || separator == len(environment)-1 {
			continue
		}
		pair, timeframe := environment[:separator], environment[separator+1:]
		pairMatches := strings.Contains(strings.ToLower(pair), query)
		for strategy, job := range members {
			if job == nil || strategy == "" {
				continue
			}
			if pairMatches {
				symbols[pair] = struct{}{}
			}
			label := strategy + " " + pair + " " + timeframe
			if strings.Contains(strings.ToLower(label), query) {
				items = append(items, PaletteItem{
					Kind: "job", Label: label, Pair: pair, Timeframe: timeframe, Strategy: strategy,
				})
			}
		}
	}
	for pair := range symbols {
		items = append(items, PaletteItem{Kind: "symbol", Label: pair, Pair: pair})
	}
	slices.SortFunc(items, func(a, b PaletteItem) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Label, b.Label),
			cmp.Compare(a.Pair, b.Pair), cmp.Compare(a.Timeframe, b.Timeframe), cmp.Compare(a.Strategy, b.Strategy))
	})
	return items[:min(len(items), PaletteLimit)]
}
