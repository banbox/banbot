package live

import (
	"cmp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/gofiber/fiber/v2"
)

const paletteLimit = 24

type paletteItem struct {
	Kind      string `json:"kind"`
	Label     string `json:"label"`
	Pair      string `json:"pair,omitempty"`
	Timeframe string `json:"timeframe,omitempty"`
	Strategy  string `json:"strategy,omitempty"`
}

type paletteCapabilities struct {
	Logs   bool `json:"logs"`
	Config bool `json:"config"`
	Rebate bool `json:"rebate"`
	Tools  bool `json:"tools"`
}

type paletteResponse struct {
	Data         []paletteItem       `json:"data"`
	Capabilities paletteCapabilities `json:"capabilities"`
}

func (h *apiHandlers) getPalette(c *fiber.Ctx) error {
	verified, _ := c.Locals(jwtVerifiedKey{}).(bool)
	user, _ := c.Locals("user").(string)
	if !verified || user == "" {
		return fiber.ErrUnauthorized
	}
	if roles, ok := c.Locals("accounts").(map[string]string); !ok || roles == nil {
		return fiber.ErrForbidden
	}
	return h.withStatusAccount(c, func(account string) error {
		raw := c.Query("q")
		if len(raw) > utf8.UTFMax*120 || utf8.RuneCountInString(raw) > 120 {
			return fiber.NewError(fiber.StatusBadRequest, "search query is too long")
		}
		query := strings.ToLower(strings.TrimSpace(raw))
		privatePages := h.runEnv() != core.RunEnvDryRun && !h.hubCredentialsRequired()
		if privatePages && h.runtime() && h.deps.SharedExecution == nil {
			privatePages = !h.unboundAccount(account)
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		return c.JSON(paletteResponse{
			Data: h.paletteItems(account, query),
			Capabilities: paletteCapabilities{
				Logs: true, Config: true, Rebate: privatePages, Tools: privatePages,
			},
		})
	})
}

func (h *apiHandlers) paletteItems(account, query string) []paletteItem {
	items := make([]paletteItem, 0, paletteLimit)
	if strings.Contains(strings.ToLower(account), query) {
		items = append(items, paletteItem{Kind: "account", Label: account})
	}
	if query == "" {
		return items
	}

	var jobs map[string]map[string]*strat.StratJob
	if h.runtime() {
		jobs = h.deps.Strategies.JobMapsView(account)
	} else {
		jobs = strat.LegacyJobMapsSnapshot(account)
	}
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
