package live

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"

	"github.com/banbox/banbot/web/inspect"
	"github.com/gofiber/fiber/v2"
)

const (
	inspectResultsEnv     = "BANBOT_INSPECT_RESULTS_DIR"
	maxInspectResultBytes = 1 << 20
)

type inspectResultResponse struct {
	Available bool            `json:"available"`
	Report    *inspect.Report `json:"report,omitempty"`
}

func (h *apiHandlers) regInspectAPI(api fiber.Router, auth fiber.Handler) {
	api.Get("/api/inspect_result", auth, h.getInspectResult)
}

func (h *apiHandlers) getInspectResult(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if _, ok := c.Locals("accounts").(map[string]string); !ok {
		return fiber.ErrUnauthorized
	}
	account := c.Query("account")
	if account == "" {
		return fiber.NewError(fiber.StatusBadRequest, "query parameter `account` missing")
	}
	// Use the query account as the sole input to the dashboard account check.
	c.Request().Header.Set("X-Account", account)
	return h.withStatusAccount(c, func(account string) error {
		dir := os.Getenv(inspectResultsEnv)
		if dir == "" {
			return c.JSON(inspectResultResponse{})
		}
		report, err := readInspectResult(dir, account)
		if errors.Is(err, fs.ErrNotExist) {
			return c.JSON(inspectResultResponse{})
		}
		if err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, "inspector result unavailable")
		}
		return c.JSON(inspectResultResponse{Available: true, Report: report})
	})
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
	if !info.Mode().IsRegular() || info.Size() > maxInspectResultBytes {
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
	if !info.Mode().IsRegular() || info.Size() > maxInspectResultBytes {
		return nil, fs.ErrInvalid
	}
	data, err := io.ReadAll(io.LimitReader(file, maxInspectResultBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxInspectResultBytes {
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
