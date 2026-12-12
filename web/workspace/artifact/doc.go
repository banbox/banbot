// Package artifact holds the backtest artifact logic of the developer workspace: atomic batch and grid
// submission with idempotent receipts, reruns from a saved configuration, and root-confined readers of the
// files a finished backtest leaves behind (configuration, report, order lifecycle, factor events). It knows
// nothing of HTTP, MCP or the dev server; web/dev supplies Deps and adapts the results to operations.
package artifact

import "fmt"

// Kind classifies an Error so adapters can map it to their own error vocabulary.
type Kind uint8

const (
	Invalid Kind = iota + 1
	NotFound
	Forbidden
	Conflict
	Unavailable
	InProgress
	Internal
)

// Error is a classified failure of an artifact operation. Stage is the pipeline step ("artifact" by
// default, "validation" for input checks).
type Error struct {
	Kind          Kind
	Stage         string
	Field, Reason string
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Field, e.Reason) }

func fail(kind Kind, field, reason string) *Error {
	return &Error{Kind: kind, Stage: "artifact", Field: field, Reason: reason}
}
