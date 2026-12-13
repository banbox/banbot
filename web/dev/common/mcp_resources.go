package common

import (
	"strconv"
	"strings"

	"github.com/banbox/banbot/web/mcp"
)

const (
	McpBacktestResourceBase = "banbot://reports/v1/backtests/"
	McpOptimizeResourceBase = "banbot://reports/v1/optimizations/"
)

func McpReportResourceID(uri, base, suffix string) (int64, error) {
	path, hasPrefix := strings.CutPrefix(uri, base)
	rawID, hasSuffix := strings.CutSuffix(path, suffix)
	id, err := strconv.ParseInt(rawID, 10, 64)
	if !hasPrefix || !hasSuffix || err != nil || id <= 0 || rawID != strconv.FormatInt(id, 10) {
		return 0, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "uri", Reason: "report resource was not found"}
	}
	return id, nil
}
