package op

import (
	"encoding/base64"
	"math"
	"strconv"
)

// PageIn is the paging input shared by every list operation: an opaque cursor taken from the previous
// reply's next_cursor and a limit bounded by Meta.Paging. Embed it in an operation's input.
type PageIn struct {
	Cursor string `json:"cursor,omitempty" query:"cursor" jsonschema:"Opaque cursor from the previous page's next_cursor; omit for the first page"`
	Limit  int    `json:"limit,omitempty" query:"limit" jsonschema:"Maximum items per page; bounded per operation"`
}

// Page is the reply of every list operation. NextCursor is empty on the last page.
type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

// Cursorer is implemented by outputs that carry a next page cursor; the MCP adapter copies it
// to the tool result's source.next_cursor.
type Cursorer interface{ Next() string }

// Next returns the cursor of the following page.
func (p Page[T]) Next() string { return p.NextCursor }

// NewPage builds a page from rows fetched with limit+1 probing: when more than limit rows came back,
// the extra row is dropped and next(lastKept) becomes the cursor. A nil slice becomes an empty list.
func NewPage[T any](rows []T, limit int, next func(last T) string) Page[T] {
	if rows == nil {
		rows = []T{}
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
		return Page[T]{Items: rows, NextCursor: next(rows[limit-1])}
	}
	return Page[T]{Items: rows}
}

// IntCursor encodes an integer position (an ID, a timestamp or an offset) as an opaque cursor.
func IntCursor(n int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(n, 10)))
}

// ParseIntCursor decodes a cursor made by IntCursor. The empty cursor means the first page and
// returns (0, nil); anything else that is not a cursor is an invalid_argument error on field cursor.
func ParseIntCursor(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, Invalid("cursor", "cursor is not valid")
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || n < 0 {
		return 0, Invalid("cursor", "cursor is not valid")
	}
	return n, nil
}

// ParseOffsetCursor is ParseIntCursor for cursors that index in memory or count rows: the value
// must fit an int, also on 32-bit builds.
func ParseOffsetCursor(cursor string) (int, error) {
	n, err := ParseIntCursor(cursor)
	if err != nil {
		return 0, err
	}
	if n > math.MaxInt {
		return 0, Invalid("cursor", "cursor is not valid")
	}
	return int(n), nil
}

// Ack is the reply of an operation that only changes state.
type Ack struct {
	OK bool `json:"ok"`
}

// TaskRef is implemented by outputs that describe one background task; the MCP adapter copies the
// ID to the tool result's source.task_id.
type TaskRef interface{ RefTaskID() int64 }
