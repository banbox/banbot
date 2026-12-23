package data

import (
	"fmt"
	"github.com/banbox/banbot/web/workspace/fail"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	utils2 "github.com/banbox/banexg/utils"
)

// ValidTool reports whether action is a maintenance action of the data tools.
func ValidTool(action string) bool {
	switch action {
	case "download", "export", "import", "purge", "correct":
		return true
	}
	return false
}

// ToolNeedsMarket reports whether the action works on the data venue of one market; export and import work
// on the shared storage.
func ToolNeedsMarket(action string) bool { return action != "export" && action != "import" }

// CheckTool names the first missing or malformed argument of a data tool request, or returns "".
func CheckTool(action, folder string, periods []string, startMs, endMs int64) string {
	if !ValidTool(action) {
		return "invalid action"
	}
	if !ToolNeedsMarket(action) {
		if folder == "" {
			return "folder is required"
		}
	} else if action == "purge" {
		// The purge removes every stored bar of the timeframes; a range would suggest otherwise.
		if startMs != 0 || endMs != 0 {
			return "purge removes all stored data of the selected periods and takes no time range"
		} else if len(periods) == 0 {
			return "periods is required"
		}
	} else if action == "download" {
		if startMs == 0 {
			return "startTime is required"
		} else if endMs != 0 && endMs <= startMs {
			return "endTime must be after startTime"
		} else if len(periods) == 0 {
			return "periods is required"
		}
	}
	if action == "download" {
		for _, tf := range periods {
			seconds, err := utils2.TFToSecSafe(tf)
			if err != nil || seconds <= 0 {
				return "invalid download timeframe"
			}
		}
	}
	return ""
}

// ToolPlan describes an unconfirmed data tool run. concurrency is the download concurrency of the runtime.
func ToolPlan(action, market, venue, folder string, pairs int, periods []string, startMs, endMs int64, concurrency int) string {
	msg := fmt.Sprintf("\nMarket: %s\nVenue: %s\nPairs: %v\nPeriods: %v\nStart: %s\nEnd: %s\n",
		market, venue, pairs, periods, planTime(startMs), planTime(endMs))
	if action == "download" {
		barNum := 0
		for _, tf := range periods {
			tfMSec := int64(utils2.TFToSecs(tf)) * 1000
			barNum += int((endMs-startMs)/tfMSec) * pairs
		}
		concurrency = max(concurrency, 1)
		totalMins := barNum/concurrency/core.DownKNumMin + 1
		msg += fmt.Sprintf("Cost Time: %d Hours %d Minutes", totalMins/60, totalMins%60)
	} else if action == "purge" {
		msg = fmt.Sprintf("\nMarket: %s\nVenue: %s\nPairs: %v\nPeriods: %v\nTime range: all stored data of these periods is deleted\nThe adjustment factors and corporate actions of these pairs are deleted too",
			market, venue, pairs, periods)
	} else if !ToolNeedsMarket(action) {
		msg = fmt.Sprintf("\nFolder: %s", folder)
	}
	return msg
}

// planTime renders a plan bound for the confirmation dialog.
func planTime(ms int64) string {
	if ms == 0 {
		return "-"
	}
	return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04 UTC")
}

// ToolProgress lists the progress stages of an action and their weights.
func ToolProgress(action string) ([]string, []float64) {
	switch action {
	case "download":
		return []string{"downKline"}, []float64{1}
	case "export":
		return []string{"holes", "kline"}, []float64{1, 5}
	case "import":
		return []string{"kline", "range"}, []float64{3, 1}
	case "purge":
		return []string{"purge"}, []float64{1}
	default:
		// the stages series.SyncKlineTFsWithDeps reports: a name missing here panics the task
		return []string{"fixKInfoZeros", "syncTfRanges"}, []float64{1, 9}
	}
}

// ToolFolder resolves a maintenance folder inside the data directory.
func ToolFolder(root, folder string) (string, error) {
	invalid := fail.Invalid("folder", "expected a folder path inside the data directory")
	if root == "" || strings.TrimSpace(folder) == "" || tasks.HasParentPathComponent(folder) ||
		strings.HasPrefix(folder, "$") || strings.HasPrefix(folder, "@") {
		return "", invalid
	}
	root = filepath.Clean(root)
	path := folder
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	if path = filepath.Clean(path); path == root || !tasks.PathWithin(path, root) {
		return "", invalid
	}
	return path, nil
}
