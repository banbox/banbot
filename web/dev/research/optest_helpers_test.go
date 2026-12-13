package research

import (
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/web/mcp"
)

// resultData decodes the data of a tool result into T; operation results travel as raw JSON.
func resultData[T any](t *testing.T, result mcp.Result) (T, bool) {
	t.Helper()
	var out T
	raw, err := json.Marshal(result.Data)
	if err != nil || result.Data == nil {
		return out, false
	}
	return out, json.Unmarshal(raw, &out) == nil
}

// mustData decodes the data of a tool result into T and fails the test when it is absent.
func mustData[T any](t *testing.T, result mcp.Result) T {
	t.Helper()
	out, ok := resultData[T](t, result)
	if !ok {
		t.Fatalf("result has no %T data: %+v", out, result)
	}
	return out
}
