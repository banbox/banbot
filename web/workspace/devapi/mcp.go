package devapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

const (
	McpBacktestResourceBase = "banbot://reports/v1/backtests/"
	McpOptimizeResourceBase = "banbot://reports/v1/optimizations/"
)

type McpPathArgs struct {
	Path string `json:"path" validate:"required" jsonschema:"Strategy project relative Go source path"`
}

type McpStrategyArgs struct {
	Name   string `json:"name" validate:"required" jsonschema:"Registered strategy name or factor catalog ID"`
	Engine string `json:"engine,omitempty" jsonschema:"Optional engine: time_series or factor"`
}

type McpSaveArgs struct {
	McpPathArgs
	Content string `json:"content"`
	Digest  string `json:"digest"`
}

type McpTaskArgs struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent task ID"`
}

var McpBuildTarget = regexp.MustCompile(`^[a-z0-9]+$`)

// McpIdem is the process-local idempotency journal of the write tools; Do is the method of the embedded
// mcp.Idempotency.
type McpIdem struct{ mcp.Idempotency }

// McpNeedConfirm is the confirm gate shared by destructive research tools. Without confirm=true the tool
// performs no change and returns the summary for the user to approve.
func McpNeedConfirm(confirm bool, summary map[string]any) (any, bool) {
	if confirm {
		return nil, false
	}
	summary["confirmation_required"] = true
	summary["next"] = "ask the user to approve, then repeat the call with confirm=true and the same idempotency_key"
	return summary, true
}

// McpReportResourceID parses the numeric ID of a report resource URI.
func McpReportResourceID(uri, base, suffix string) (int64, error) {
	path, hasPrefix := strings.CutPrefix(uri, base)
	rawID, hasSuffix := strings.CutSuffix(path, suffix)
	id, err := strconv.ParseInt(rawID, 10, 64)
	if !hasPrefix || !hasSuffix || err != nil || id <= 0 || rawID != strconv.FormatInt(id, 10) {
		return 0, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "uri", Reason: "report resource was not found"}
	}
	return id, nil
}

func SetMCPTaskSource(source *mcp.Source, task *ormu.Task) {
	source.TaskID = &task.ID
	if task.StartAt > 0 {
		source.StartMS = &task.StartAt
	}
	if task.StopAt > 0 {
		source.EndMS = &task.StopAt
	}
}

func McpTaskView(task *ormu.Task) map[string]any {
	result := task.ToMap()
	report.AppendMetadata(task, result)
	OmitMCPTaskInternals(result)
	return result
}

func OmitMCPTaskInternals(task map[string]any) {
	for _, name := range []string{"args", "config", "info", "reportPaths"} {
		delete(task, name)
	}
}

// McpSubmission is the MCP view of an idempotent submission; the key store lives in the workspace.
type McpSubmission struct{ Sub *tasks.Submission }

func NewMCPSubmission(mode, key string, input any) (*McpSubmission, error) {
	if strings.TrimSpace(key) == "" || len(key) > 128 {
		return nil, &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "idempotency_key", Reason: "expected a nonempty key of at most 128 bytes"}
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	return &McpSubmission{Sub: tasks.NewSubmission(mode, key, raw)}, nil
}

func (s *McpSubmission) Begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return s.Sub.Begin(ctx, db)
}

func (s *McpSubmission) Lookup(ctx context.Context, tx *sql.Tx) (*ormu.Task, error) {
	task, err := s.Sub.Lookup(ctx, tx)
	return task, McpSubmissionError(err)
}

func (s *McpSubmission) Finish(ctx context.Context, tx *sql.Tx, id int64) error {
	return s.Sub.Finish(ctx, tx, id)
}

// ValidateWebAuth requires a password when the server binds beyond loopback.
func ValidateWebAuth(host, password string) error {
	ip := net.ParseIP(strings.Trim(host, "[]"))
	if password == "" && !strings.EqualFold(host, "localhost") && !ip.IsLoopback() {
		return fmt.Errorf("web password is required when binding to %s", host)
	}
	return nil
}

// AgentLocalGuard admits the agent routes only for same-origin local requests (basic auth lifts the host rule).
func AgentLocalGuard(webBasic bool) fiber.Handler {
	return func(c *fiber.Ctx) error {
		host := string(c.Request().Header.Host())
		if !webBasic {
			name, _, err := net.SplitHostPort(host)
			if err != nil {
				name = host
			}
			if ValidateWebAuth(name, "") != nil {
				return fiber.ErrForbidden
			}
		}
		// Basic credentials may be sent automatically by the browser.
		if origin := c.Get("Origin"); origin != "" && !strings.EqualFold(origin, c.Protocol()+"://"+host) {
			return fiber.ErrForbidden
		}
		switch c.Get("Sec-Fetch-Site") {
		case "", "none", "same-origin":
			return c.Next()
		default:
			return fiber.ErrForbidden
		}
	}
}
