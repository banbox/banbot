package task

import (
	"encoding/json"
	"regexp"
	"strings"

	"github.com/banbox/banbot/web/workspace/fail"
)

// failureReasonLimit bounds the reason copied into a task record; the whole output stays in the failure log.
const failureReasonLimit = 600

var logLine = regexp.MustCompile(`^\d{4}[/-]\d{2}[/-]\d{2}[ T]`)

var (
	exitPrefix = regexp.MustCompile(`^exit status \d+: `)
	// absoluteDir is the directory part of an absolute path (not the path of a URL), which a client is not told.
	absoluteDir = regexp.MustCompile("(^|[\\s\"'`=(\\[])(?:[A-Za-z]:)?[/\\\\](?:[^\\s\"'`:()\\[\\]/\\\\]+[/\\\\])+")
)

// PublicFailure is the first line of the reason stored in a failed task's info (plain text, or a JSON object that
// holds it), as a client may read it: no stack, secrets or server directories, and bounded. "" when none is stored.
func PublicFailure(info string) string {
	var fields struct {
		Info  string `json:"info"`
		Error string `json:"error"`
	}
	if json.Unmarshal([]byte(info), &fields) == nil {
		info = fields.Error
		if info == "" {
			info = fields.Info
		}
	}
	info, _, _ = strings.Cut(SafeText(info), "\n")
	info = absoluteDir.ReplaceAllString(exitPrefix.ReplaceAllString(info, ""), "$1")
	return fail.Bounded(strings.TrimSpace(info))
}

// FailureReason picks the last error a worker process wrote: the command's "Error: " line, else a Go panic or
// fatal error, else the last ERROR log line. Stack frames are left out; "" when the output names no error.
func FailureReason(output string) string {
	if len(output) > LogLimit {
		output = output[len(output)-LogLimit:]
	}
	lines := strings.Split(output, "\n")
	last := func(match func(string) int) string {
		for i := len(lines) - 1; i >= 0; i-- {
			at := match(lines[i])
			if at < 0 {
				continue
			}
			text := []string{strings.TrimSpace(lines[i][at:])}
			// a message may continue over a few lines
			for _, line := range lines[i+1 : min(i+4, len(lines))] {
				trimmed := strings.TrimSpace(line)
				if trimmed == "" || trimmed != line || logLine.MatchString(line) ||
					strings.HasPrefix(line, "goroutine ") || strings.HasPrefix(line, "Usage:") {
					break
				}
				text = append(text, trimmed)
			}
			return strings.Join(text, " ")
		}
		return ""
	}
	prefix := func(prefixes ...string) func(string) int {
		return func(line string) int {
			for _, p := range prefixes {
				if strings.HasPrefix(line, p) {
					return len(p)
				}
			}
			return -1
		}
	}
	reason := last(prefix("Error: "))
	if reason == "" {
		if reason = last(prefix("panic: ", "fatal error: ")); reason != "" {
			reason = "panic: " + reason
		}
	}
	if reason == "" {
		reason = last(func(line string) int {
			if i := strings.Index(line, " ERROR "); i >= 0 && logLine.MatchString(line) {
				return i + len(" ERROR ")
			}
			return -1
		})
	}
	reason = SafeText(reason)
	if runes := []rune(reason); len(runes) > failureReasonLimit {
		reason = string(runes[:failureReasonLimit]) + "..."
	}
	return reason
}
