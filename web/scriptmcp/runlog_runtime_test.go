package scriptmcp

import (
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
)

// Runtime runs show up in the same bounded, paged log as script_run ones.
func TestAppendRuntimeRecords(t *testing.T) {
	l := NewRunLog(2)
	l.AppendRuntime(script.SlotSignal, "a", "h", 10, time.Millisecond, &script.Result{Logs: []script.LogLine{{Level: "info", Text: "hi"}}}, nil)
	l.AppendRuntime(script.SlotSignal, "a", "h", 20, time.Second, nil, &script.ScriptError{Kind: "timeout", Message: "slow\nstack"})
	l.AppendRuntime(script.SlotSignal, "a", "h", 30, 0, nil, &script.ScriptError{Kind: "runtime", Message: strings.Repeat("x", 999)})
	page, next := l.Page("a", false, false, 0, 10)
	if len(page) != 2 || next != 0 {
		t.Fatalf("ring not bounded: %d", len(page))
	}
	if r := page[1]; r.OK || r.ErrorKind != "timeout" || r.Error != "slow" || r.DurationMS != 1000 || r.Origin != "runtime" || r.TimeMS != 20 {
		t.Fatalf("%+v", r)
	}
	if len(page[0].Error) != 240 {
		t.Fatal(len(page[0].Error))
	}
}
