package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"

	"github.com/banbox/banbot/web/inspect"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

const (
	InspectResultsEnv     = "BANBOT_INSPECT_RESULTS_DIR"
	MaxInspectResultBytes = 1 << 20
)

type inspectResultResponse struct {
	Available bool            `json:"available"`
	Report    *inspect.Report `json:"report,omitempty"`
}

type inspectResultIn struct {
	Account string `json:"account" query:"account" validate:"required" jsonschema:"Account of the robot; it must be granted to the login"`
}

// inspectResultOp is the full inspector report of an account; it is REST only (the Agent's get_inspect_result
// reports finding codes and counts).
func (h *Dashboard) InspectResultOp() op.Op {
	return common.AccountOp(h.Core, op.Meta{Name: "get_inspect_report", Path: "/inspect_result", Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true,
		Summary: "Read the latest full inspector report of an account"},
		func(_ context.Context, account string, _ inspectResultIn) (inspectResultResponse, error) {
			dir := os.Getenv(InspectResultsEnv)
			if dir == "" {
				return inspectResultResponse{}, nil
			}
			report, err := readInspectResult(dir, account)
			if errors.Is(err, fs.ErrNotExist) {
				return inspectResultResponse{}, nil
			}
			if err != nil {
				return inspectResultResponse{}, &mcp.ToolError{Code: mcp.CodeInternal, Stage: "execution", Reason: "inspector result unavailable"}
			}
			return inspectResultResponse{Available: true, Report: report}, nil
		})
}

// inspectPrincipal binds the request to the account named by the query: the query account is the sole input to
// the dashboard account check.
func (h *Dashboard) inspectPrincipal(c *fiber.Ctx) (op.Principal, error) {
	if _, ok := c.Locals("accounts").(map[string]string); !ok {
		return op.Principal{}, fiber.ErrUnauthorized
	}
	account := c.Query("account")
	if account == "" {
		return op.Principal{}, fiber.NewError(fiber.StatusBadRequest, "query parameter `account` missing")
	}
	c.Request().Header.Set("X-Account", account)
	return h.AccountPrincipal(c)
}

func (h *Dashboard) RegInspectAPI(api fiber.Router, auth fiber.Handler) {
	op.Fiber(api.Group("/api"), op.FiberOptions{Principal: h.inspectPrincipal, Before: []fiber.Handler{auth}}, h.InspectResultOp())
}

func readInspectResult(dir, account string) (*inspect.Report, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	name := inspect.ResultFilename(account)
	// Reject special files and symlinks before opening, then check the opened file.
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > MaxInspectResultBytes {
		return nil, fs.ErrInvalid
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > MaxInspectResultBytes {
		return nil, fs.ErrInvalid
	}
	data, err := io.ReadAll(io.LimitReader(file, MaxInspectResultBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > MaxInspectResultBytes {
		return nil, fs.ErrInvalid
	}
	var report inspect.Report
	if err := json.Unmarshal(data, &report); err != nil {
		return nil, err
	}
	if report.Account != account || report.Node == "" || report.SnapshotAt.IsZero() {
		return nil, fs.ErrInvalid
	}
	report.Summary = ""
	if report.Findings == nil {
		report.Findings = []inspect.Finding{}
	}
	if report.Unavailable == nil {
		report.Unavailable = []inspect.Finding{}
	}
	return &report, nil
}
