package config

import (
	"errors"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banexg/errs"
)

// envShortValue is the length below which a substituted value is scrubbed only from the messages of the
// fields it was expanded into (a one-character value would otherwise mangle unrelated messages).
const envShortValue = 4

// envScrub remembers what ${VAR} expansion put into a configuration so no returned message echoes it:
// every substituted value, and the leaf paths whose text contains one. Validation messages quote the value
// that failed a rule (enum, type and range errors), and such a value may be a secret read from the
// environment.
type envScrub struct {
	values []string        // substituted variable values, longest first
	fields map[string]bool // leaf paths whose text came from an expansion
}

func (e *envScrub) add(values []string, paths map[string]bool) {
	if len(values) == 0 {
		return
	}
	for _, v := range values {
		if !slices.Contains(e.values, v) {
			e.values = append(e.values, v)
		}
	}
	sort.Slice(e.values, func(i, j int) bool {
		return len(e.values[i]) > len(e.values[j]) || len(e.values[i]) == len(e.values[j]) && e.values[i] < e.values[j]
	})
	if e.fields == nil {
		e.fields = make(map[string]bool)
	}
	for path := range paths {
		e.fields[path] = true
	}
}

func (e *envScrub) empty() bool { return e == nil || len(e.values) == 0 }

// related reports whether field is one of the expanded paths or a parent or child of one.
func (e *envScrub) related(field string) bool {
	if field == "" {
		return false
	}
	for path := range e.fields {
		if path == field || strings.HasPrefix(path, field+".") || strings.HasPrefix(path, field+"[") ||
			strings.HasPrefix(field, path+".") || strings.HasPrefix(field, path+"[") {
			return true
		}
	}
	return false
}

// text masks the substituted values in msg; field names the configuration path the message is about ("" when
// unknown, in which case it is derived from the message start).
func (e *envScrub) text(msg, field string) string {
	if e.empty() {
		return msg
	}
	if field == "" {
		field = fieldOf(msg)
		if field == "" {
			if _, rest, ok := strings.Cut(msg, ": "); ok {
				field = fieldOf(rest)
			}
		}
	}
	all := e.related(field)
	for _, v := range e.values {
		if len(v) >= envShortValue || all {
			msg = strings.ReplaceAll(msg, v, "***")
		}
	}
	return msg
}

func (e *envScrub) texts(msgs []string) []string {
	if e.empty() {
		return msgs
	}
	out := make([]string, len(msgs))
	for i, msg := range msgs {
		out[i] = e.text(msg, "")
	}
	return out
}

func (e *envScrub) issues(issues []Issue) []Issue {
	if e.empty() {
		return issues
	}
	out := slices.Clone(issues)
	for i := range out {
		out[i].Message = e.text(out[i].Message, out[i].Field)
	}
	return out
}

// scrubErr is the scrubber of the values a configuration was expanded with (nil when it had none).
func (c *Config) scrubErr(err *errs.Error) *errs.Error {
	if c == nil || c.scrub == nil {
		return err
	}
	return c.scrub.err(err)
}

// err returns err with every message scrubbed; the error code is kept.
func (e *envScrub) err(err *errs.Error) *errs.Error {
	if err == nil || e.empty() {
		return err
	}
	if issues := IssuesOf(err); len(issues) > 0 {
		return errs.New(err.Code, &IssueList{Issues: e.issues(issues)})
	}
	return errs.New(err.Code, errors.New(e.text(err.Message(), "")))
}
