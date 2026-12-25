// Package publictext makes a diagnostic text fit for people who must not see the host: status conditions, the rule
// journal, start refusals and notifications. Call stacks and goroutine dumps are removed and host file paths are
// cut to their file name. The full text stays in the logs.
package publictext

import (
	"errors"
	"reflect"
	"regexp"
	"strings"

	"github.com/banbox/banexg/errs"
)

var (
	// a frame line of errs.CallStack ("  at /path/file.go:13 pkg.Func") or of a Go trace (a tab, path, line)
	frameLine = regexp.MustCompile(`(?m)\r?\n?^[ \t]+(at [^\n]*:\d+[^\n]*|[^ \t\n][^\n]*\.go:\d+[^\n]*)$`)
	// the same frame after its line breaks were lost (flattened or clipped text)
	inlineFrame = regexp.MustCompile(`(\s|\\n)+at (/|[A-Za-z]:[\\/])[^\s]*:\d+( [^\s\\]+)?`)
	// "goroutine 1 [running]:" and everything after it
	dump = regexp.MustCompile(`(?s)(\r?\n)*(panic: )?goroutine \d+ \[[^\]]*\]:.*`)
	// an absolute path below a directory of a host: the whole match but its last element goes
	unixPath = regexp.MustCompile(`(^|[^A-Za-z0-9._~/-])(?:file://)?/(?:Users|home|root|var|tmp|private|Volumes|opt|usr|etc|mnt|srv|data|app|work|workspace|go|builds|nix|run|Library|Applications)/(?:[^\s"'(),;:=\[\]{}<>]*/)*`)
	goPath   = regexp.MustCompile(`(^|[^A-Za-z0-9._~/-])/(?:[^\s"'(),;:=\[\]{}<>]*/)+([^\s"'(),;:=\[\]{}<>/]+\.go\b)`)
	winPath  = regexp.MustCompile(`\b[A-Za-z]:[\\/](?:[^\s"'(),;:\\/]+[\\/])+`)
)

// Text returns s without stacks and host paths.
func Text(s string) string {
	if !strings.ContainsAny(s, "/\\") && !strings.Contains(s, "goroutine ") {
		return s
	}
	s = dump.ReplaceAllString(s, "")
	s = frameLine.ReplaceAllString(s, "")
	s = inlineFrame.ReplaceAllString(s, "")
	s = goPath.ReplaceAllString(s, "$1$2")
	s = unixPath.ReplaceAllString(s, "$1")
	s = winPath.ReplaceAllString(s, "")
	return strings.TrimRight(s, " \t\r\n")
}

// Error is the public text of err: a typed engine error without its stack.
func Error(err error) string {
	if err == nil {
		return ""
	}
	var be *errs.Error
	if errors.As(err, &be) && err == error(be) {
		return Text(be.Short())
	}
	return Text(err.Error())
}

// Map returns m with every string in it, at any depth of maps and slices, made public. m is not changed.
func Map(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = value(v)
	}
	return out
}

func value(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return Text(x)
	case error:
		return Error(x)
	case map[string]any:
		return Map(x)
	case []map[string]any:
		out := make([]map[string]any, len(x))
		for i := range x {
			out[i] = Map(x[i])
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = value(x[i])
		}
		return out
	case []string:
		out := make([]string, len(x))
		for i := range x {
			out[i] = Text(x[i])
		}
		return out
	}
	// a named string type
	if r := reflect.ValueOf(v); r.Kind() == reflect.String {
		return Text(r.String())
	}
	return v
}
