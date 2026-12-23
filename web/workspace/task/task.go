// Package task holds the task center rules of the developer workspace that do not depend on the web
// server: the task status lifecycle, the secret-redacted task log reader and the failure summary.
package task

import (
	"encoding/json"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/banbox/banbot/web/workspace/fail"

	"github.com/banbox/banbot/orm/ormu"
)

// Status values beyond the stored scheduler states.
const (
	// StatusCancelled marks a task cancelled by the user.
	StatusCancelled = ormu.BtStatusFail + 1
	// StatusInterrupted marks a task whose executor vanished (process restart).
	StatusInterrupted = StatusCancelled + 1
)

// Modes lists the task modes shown by the task center, as an SQL IN list.
const Modes = "('data_download','data_import','data_export','build','backtest','optimize','script_run')"

// LogLimit bounds the log text of a task detail.
const LogLimit = 32 << 10

// Lifecycle names a task status and says whether it is final.
func Lifecycle(status int64) (stage string, terminal bool) {
	switch status {
	case ormu.BtStatusInit:
		return "queued", false
	case ormu.BtStatusRunning:
		return "running", false
	case ormu.BtStatusDone:
		return "succeeded", true
	case ormu.BtStatusFail:
		return "failed", true
	case StatusCancelled:
		return "cancelled", true
	case StatusInterrupted:
		return "interrupted", true
	default:
		return "unknown", false
	}
}

var urlCredentials = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)[^\s/@]+@`)
var credentialField = regexp.MustCompile(`(?i)([\w-]*(?:password|passwd|pwd|passphrase|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|signature|authorization)[\w-]*["']?\s*[:=]\s*)(?:"[^"\n]*"|'[^'\n]*'|(?:basic|bearer)\s+[^\s,;}]+|[^\s,;&}]+)`)

// SafeText masks URL credentials and secret-looking fields in text that is shown to a client.
func SafeText(text string) string {
	text = fail.StripStack(text)
	text = urlCredentials.ReplaceAllString(text, "${1}[redacted]@")
	return credentialField.ReplaceAllString(text, "${1}[redacted]")
}

// LogTail keeps the last LogLimit bytes of raw and redacts them. partial reports earlier
// truncation; the first line of a truncated text is dropped because it may start inside a secret.
func LogTail(raw string, partial bool) (string, bool) {
	if len(raw) > LogLimit {
		raw, partial = raw[len(raw)-LogLimit:], true
	}
	if partial {
		_, raw, _ = strings.Cut(raw, "\n")
	}
	return SafeText(raw), partial
}

// ReadLog reads the redacted tail of the regular file name inside root.
func ReadLog(root *os.Root, name string) (string, bool) {
	// Stat first to skip pipes and devices in old or manually imported reports.
	info, err := root.Stat(name)
	if err != nil || !info.Mode().IsRegular() {
		return "", false
	}
	file, err := root.Open(name)
	if err != nil {
		return "", false
	}
	defer file.Close()
	size := info.Size()
	data, err := io.ReadAll(io.NewSectionReader(file, max(0, size-LogLimit), min(size, LogLimit)))
	if err != nil {
		return "", false
	}
	return LogTail(string(data), size > LogLimit)
}

// Failure summarises why a failed task failed, redacted; it is empty for other states.
func Failure(task *ormu.Task) string {
	if task.Status != ormu.BtStatusFail {
		return ""
	}
	var info struct {
		Info string `json:"info"`
		Run  struct {
			Errors []string `json:"errors"`
		} `json:"run"`
	}
	if json.Unmarshal([]byte(task.Info), &info) == nil {
		return SafeText(strings.TrimSpace(strings.Join(append([]string{info.Info}, info.Run.Errors...), "\n")))
	}
	return SafeText(task.Info)
}
