package live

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

const paletteLimit = 24

type paletteItem = base.PaletteItem

// searchPalette answers the palette of the principal's account. Only a freshly verified login may use it.
func (h *apiHandlers) searchPalette(ctx context.Context, _ *apiHandlers, query string) (base.PaletteOut, error) {
	p, _ := op.PrincipalFrom(ctx)
	if !p.Verified || p.User == "" {
		return base.PaletteOut{}, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authorization", Reason: "a fresh login is required"}
	}
	if p.Roles == nil {
		return base.PaletteOut{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "no account is granted to this login"}
	}
	account := p.Account
	privatePages := h.runEnv() != core.RunEnvDryRun && !h.hubCredentialsRequired()
	if privatePages && !h.dashboardLedgerBinding(false).HasOwner() {
		privatePages = !h.unboundAccount(account)
	}
	return base.PaletteOut{
		Data:         h.paletteItems(account, query),
		Capabilities: &base.PaletteCapabilities{Logs: true, Config: true, Rebate: privatePages, Tools: privatePages},
	}, nil
}

func (h *apiHandlers) paletteItems(account, query string) []paletteItem {
	items := make([]paletteItem, 0, paletteLimit)
	if strings.Contains(strings.ToLower(account), query) {
		items = append(items, paletteItem{Kind: "account", Label: account})
	}
	if query == "" {
		return items
	}

	jobs := h.jobs(account)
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
				items = append(items, paletteItem{
					Kind: "job", Label: label, Pair: pair, Timeframe: timeframe, Strategy: strategy,
				})
			}
		}
	}
	for pair := range symbols {
		items = append(items, paletteItem{Kind: "symbol", Label: pair, Pair: pair})
	}
	slices.SortFunc(items, func(a, b paletteItem) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Label, b.Label),
			cmp.Compare(a.Pair, b.Pair), cmp.Compare(a.Timeframe, b.Timeframe), cmp.Compare(a.Strategy, b.Strategy))
	})
	return items[:min(len(items), paletteLimit)]
}
