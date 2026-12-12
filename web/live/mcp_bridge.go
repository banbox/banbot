package live

import (
	"errors"
	"regexp"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

var (
	liveTimeframe = regexp.MustCompile(`^[1-9]\d{0,3}[smhdw]$`)
	liveIncomeTyp = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,39}$`)
	liveSymbolTxt = regexp.MustCompile(`^[A-Za-z0-9:/_.\-]{1,100}$`)
)

// liveCoreError maps transport errors of the shared cores onto tool errors; every
// other error keeps its own mapping.
func liveCoreError(err error) error {
	var fe *fiber.Error
	if errors.As(err, &fe) {
		stage := "execution"
		if fe.Code == fiber.StatusBadRequest {
			stage = "validation"
		}
		return &mcp.ToolError{Code: mcp.CodeOfStatus(fe.Code), Stage: stage, Reason: fe.Message}
	}
	var failure *mcp.ToolError
	if errors.As(err, &failure) {
		return err
	}
	// A dashboard read that fails for a reason of its own (storage, exchange) is a temporary
	// unavailability to the caller; failures that blame the request keep their classification.
	if c := mcp.Classify(err); c.Code == mcp.CodeInternal {
		line, _, _ := strings.Cut(c.Reason, "\n")
		return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Reason: line}
	}
	return err
}

// liveCore runs a core of a dashboard read for the authenticated account.
func liveCore[Out any](out Out, err error) (any, error) {
	if err != nil {
		return nil, liveCoreError(err)
	}
	return out, nil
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

func trimmedLen(s string, max int) bool { return len(strings.TrimSpace(s)) <= max }

// writeJournal returns the idempotency journal of this handler set.
func (h *apiHandlers) writeJournal() *mcp.Idempotency {
	return &h.journal
}
