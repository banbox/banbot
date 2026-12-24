package botstatus

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestBoardKeepsResolvedConditionsAcrossProcesses(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	clock := func() time.Time { return now }
	path := filepath.Join(t.TempDir(), "status.json")
	b := New(path, clock)
	b.Set(LeaseExpired, "", "entries paused: lease expired (expired)", nil)
	b.Set(PositionsUnmanaged, "", "2 open position(s) are UNMANAGED", nil)
	since := now.UnixMilli()
	now = now.Add(time.Minute)
	b.Set(LeaseExpired, "", "entries paused: lease expired (missing)", nil)
	if c := b.Conditions(); len(c) != 2 || c[0].SinceMS != since {
		t.Fatalf("an open condition keeps its start: %+v", c)
	}
	// the next process: what described the old one is resolved, unmanaged positions hold until a start succeeds
	next := New(path, clock)
	got := next.Conditions()
	if len(got) != 2 || got[0].ResolvedMS == 0 || got[1].ResolvedMS != 0 {
		t.Fatalf("conditions = %+v", got)
	}
	next.Clear(PositionsUnmanaged, "")
	now = now.Add(resolvedKept + time.Millisecond)
	next.Set(HubDegraded, "", "x", nil)
	if got = next.Conditions(); len(got) != 1 || got[0].Code != HubDegraded {
		t.Fatalf("old resolved conditions stay: %+v", got)
	}
}

// Params are written with their condition, dropped once it is resolved, and give way before the file outgrows
// what a reader takes.
func TestBoardParams(t *testing.T) {
	path := filepath.Join(t.TempDir(), "status.json")
	b := New(path, nil)
	b.Set(SourceDown, "a", "down", map[string]any{"source": "a"})
	if got := b.Conditions()[0].Params["source"]; got != "a" {
		t.Fatalf("params %v", got)
	}
	b.Clear(SourceDown, "a")
	if got := b.Conditions()[0].Params; got != nil {
		t.Fatalf("resolved params %v", got)
	}
	for i := range 50 {
		b.Set(SourceDown, strconv.Itoa(i), "down", map[string]any{"error": strings.Repeat("x", 3000)})
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) > maxFileBytes || !json.Valid(data) {
		t.Fatalf("file of %d bytes: %v", len(data), err)
	}
}
