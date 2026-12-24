package botstatus

import (
	"path/filepath"
	"testing"
	"time"
)

func TestBoardKeepsResolvedConditionsAcrossProcesses(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	clock := func() time.Time { return now }
	path := filepath.Join(t.TempDir(), "status.json")
	b := New(path, clock)
	b.Set(LeaseExpired, "", "entries paused: lease expired (expired)")
	b.Set(PositionsUnmanaged, "", "2 open position(s) are UNMANAGED")
	since := now.UnixMilli()
	now = now.Add(time.Minute)
	b.Set(LeaseExpired, "", "entries paused: lease expired (missing)")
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
	next.Set(HubDegraded, "", "x")
	if got = next.Conditions(); len(got) != 1 || got[0].Code != HubDegraded {
		t.Fatalf("old resolved conditions stay: %+v", got)
	}
}
