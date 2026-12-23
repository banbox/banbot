package task

import (
	"regexp"
	"strings"
)

// failureReasonLimit bounds the reason copied into a task record; the whole output stays in the failure log.
const failureReasonLimit = 600

var logLine = regexp.MustCompile(`^\d{4}[/-]\d{2}[/-]\d{2}[ T]`)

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
