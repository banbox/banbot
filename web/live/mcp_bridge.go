package live

import (
	"context"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

var (
	liveTimeframe = regexp.MustCompile(`^[1-9]\d{0,3}[smhdw]$`)
	liveIncomeTyp = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,39}$`)
	liveSymbolTxt = regexp.MustCompile(`^[A-Za-z0-9:/_.\-]{1,100}$`)
)

// callREST runs the handler behind a dashboard route for the authenticated MCP
// account. The route's own account checks still run: the account is passed in
// the header it reads. Tools reuse it so the dashboard and the tools share one
// implementation and one set of answers.
func (h *apiHandlers) callREST(ctx context.Context, account string, handler fiber.Handler, call mcp.FiberCall) (any, error) {
	call.Header = map[string]string{"X-Account": account}
	// The MCP layer already authorized this account; grant it to the handler's own check.
	locals := make(map[any]any, len(call.Locals)+1)
	for k, v := range call.Locals {
		locals[k] = v
	}
	locals["accounts"] = map[string]string{account: "mcp"}
	call.Locals = locals
	return mcp.CallFiber(ctx, handler, call)
}

// registerLiveREST registers a read tool backed by a dashboard handler.
func registerLiveREST[Args any](h *apiHandlers, r *mcp.Registry, name, description string, handler fiber.Handler,
	prepare func(Args) (url.Values, error)) {
	registerLiveRead(r, name, description, func(ctx context.Context, account string, args Args, _ *mcp.Source) (any, error) {
		query, err := prepare(args)
		if err != nil {
			return nil, err
		}
		return h.callREST(ctx, account, handler, mcp.FiberCall{Query: query})
	})
}

func liveSetQuery(query url.Values, key, value string) {
	if value != "" {
		query.Set(key, value)
	}
}

func liveSymbolArg(field, symbol string, required bool) error {
	if symbol == "" && !required {
		return nil
	}
	if !liveSymbolTxt.MatchString(symbol) {
		return liveToolError("validation", field, "expected a symbol such as BTC/USDT:USDT")
	}
	return nil
}

func liveRange(startMS, endMS int64) error {
	if startMS < 0 || endMS < 0 || endMS != 0 && endMS <= startMS {
		return liveToolError("validation", "range", "expected a nonnegative start before end")
	}
	return nil
}

func itoa64(v int64) string { return strconv.FormatInt(v, 10) }

func trimmedLen(s string, max int) bool { return len(strings.TrimSpace(s)) <= max }

var liveWriteJournals sync.Map // *apiHandlers -> *mcp.Idempotency

// writeJournal returns the idempotency journal of this handler set.
func (h *apiHandlers) writeJournal() *mcp.Idempotency {
	journal, _ := liveWriteJournals.LoadOrStore(h, new(mcp.Idempotency))
	return journal.(*mcp.Idempotency)
}
