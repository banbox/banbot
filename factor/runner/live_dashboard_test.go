package runner

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestLiveDashboardPairsBusyAndUnsupported(t *testing.T) {
	live := &Live{ctx: context.Background()}
	if rows, ok := live.DashboardPairs(); ok || rows != nil {
		t.Fatalf("unsupported snapshot = %+v, %t", rows, ok)
	}
	live.c.Observers = &RunObservers{DashboardPairs: func() []DashboardPair { return []DashboardPair{} }}
	if rows, ok := live.DashboardPairs(); !ok || rows == nil || len(rows) != 0 {
		t.Fatalf("available empty snapshot = %+v, %t", rows, ok)
	}
	live.workMu.Lock()
	defer live.workMu.Unlock()
	if _, ok := live.DashboardPairs(); !ok {
		t.Fatal("dashboard must not contend for the execution gate")
	}
	live.dashboardBuilderBusy = true
	if _, ok := live.DashboardPairs(); ok {
		t.Fatal("snapshot available during a builder update")
	}
	live.mu.Lock()
	defer live.mu.Unlock()
	done := make(chan bool, 1)
	go func() {
		rows, ok := live.DashboardPairs()
		done <- ok || rows != nil
	}()
	select {
	case available := <-done:
		if available {
			t.Fatal("busy snapshot was available")
		}
	case <-time.After(time.Second):
		t.Fatal("busy snapshot blocked")
	}
}

func BenchmarkLiveDashboardPairsPolling(b *testing.B) {
	rows := make([]DashboardPair, 16)
	for i := range rows {
		rows[i] = DashboardPair{ID: fmt.Sprintf("Y%d / X%d", i, i), Symbols: []string{"Y", "X"}}
	}
	live := &Live{ctx: context.Background(), c: Config{Observers: &RunObservers{DashboardPairs: func() []DashboardPair { return slices.Clone(rows) }}}}
	b.Run("16_pairs", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rows, ok := live.DashboardPairs()
			if !ok || len(rows) != len(rows) {
				b.Fatal("snapshot unavailable")
			}
		}
	})
	b.Run("busy", func(b *testing.B) {
		live.mu.Lock()
		defer live.mu.Unlock()
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := live.DashboardPairs(); ok {
				b.Fatal("snapshot available during work")
			}
		}
	})
}
