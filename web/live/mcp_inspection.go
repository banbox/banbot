package live

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"time"

	"github.com/banbox/banbot/web/inspect"
	"github.com/banbox/banbot/web/mcp"
)

const mcpInspectResource = "banbot://live/v1/inspector/latest"

type mcpInspectFinding struct {
	Code  string `json:"code"`
	Count int    `json:"count"`
}

type mcpInspectSnapshot struct {
	SnapshotAt  time.Time           `json:"snapshot_at"`
	Findings    []mcpInspectFinding `json:"findings"`
	Unavailable []mcpInspectFinding `json:"unavailable"`
}

type mcpInspectResult struct {
	Available bool                `json:"available"`
	Report    *mcpInspectSnapshot `json:"report,omitempty"`
}

type mcpOperationStatus struct {
	ID          string `json:"id"`
	Action      string `json:"action"`
	Status      string `json:"status"`
	CreatedAtMS int64  `json:"created_at_ms"`
	ExpiresAtMS int64  `json:"expires_at_ms"`
}

func (h *apiHandlers) registerMCPInspection(r *mcp.Registry) {
	registerLiveRead(r, "get_inspect_result", "Read the latest inspector findings for the selected account", liveAccountRead(mcpReadInspectResult))
	mcp.RegisterResource(r, mcpInspectResource, "Latest inspector snapshot for the selected account", "application/json", mcp.Read,
		func(ctx context.Context, _ string) (string, error) {
			identity, err := mcpIdentity(ctx)
			if err != nil {
				return "", err
			}
			result, err := mcpReadInspectResult(identity.account)
			if err != nil {
				return "", err
			}
			raw, err := json.Marshal(result)
			return string(raw), err
		})
	mcp.Register(r, "list_operations", "List up to 50 of your recent approval operations for the selected account. Use get_operation for details by ID.", mcp.Read,
		func(ctx context.Context, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
			identity, err := mcpIdentity(ctx)
			if err != nil {
				return nil, err
			}
			if identity.user == "" {
				return nil, liveToolError("authorization", "user", "an authenticated user is required")
			}
			items := make([]mcpOperationStatus, 0)
			a := h.approvals
			if a == nil {
				return items, nil
			}
			records, _, err := a.store.list(a.policy.Node, identity.account, identity.user, time.Now().UnixMilli())
			if err != nil {
				return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "approval journal unavailable"}
			}
			for _, record := range records {
				status, _ := a.operationStatus(record)
				items = append(items, mcpOperationStatus{
					ID: record.ID, Action: record.Action, Status: status,
					CreatedAtMS: record.CreatedAtMS, ExpiresAtMS: record.ExpiresAtMS,
				})
			}
			return items, nil
		})
}

func mcpReadInspectResult(account string) (mcpInspectResult, error) {
	dir := os.Getenv(inspectResultsEnv)
	if dir == "" {
		return mcpInspectResult{}, nil
	}
	report, err := readInspectResult(dir, account)
	if errors.Is(err, fs.ErrNotExist) {
		return mcpInspectResult{}, nil
	}
	if err != nil {
		return mcpInspectResult{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "inspector result unavailable"}
	}
	return mcpInspectResult{Available: true, Report: &mcpInspectSnapshot{
		SnapshotAt: report.SnapshotAt, Findings: mcpInspectFindings(report.Findings),
		Unavailable: mcpInspectFindings(report.Unavailable),
	}}, nil
}

func mcpInspectFindings(findings []inspect.Finding) []mcpInspectFinding {
	result := make([]mcpInspectFinding, 0)
	seen := make(map[string]bool)
	for _, finding := range findings {
		if finding.Count > 0 && finding.KnownCode() && !seen[finding.Code] {
			result = append(result, mcpInspectFinding{Code: finding.Code, Count: finding.Count})
			seen[finding.Code] = true
		}
	}
	return result
}
