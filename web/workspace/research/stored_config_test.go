package research

import (
	"context"
	"strings"
	"testing"
)

const storedSnapshot = "exchange: {name: binance}\nbogus_knob: 1\ntime_start: '20240101'\ntime_end: '20240201'\nrun_policy:\n  - {name: Demo}\n"

func TestOptimizeDraftReadsStoredSnapshotsWithRemovedKeys(t *testing.T) {
	draft, start, end, err := OptimizeDraft(storedSnapshot, 0, 0, false)
	if err != nil || len(draft) == 0 || start <= 0 || end <= start {
		t.Fatalf("draft = %q %d %d, %v", draft, start, end, err)
	}
}

func TestBenchmarkReadsStoredSnapshotsWithRemovedKeys(t *testing.T) {
	_, err := Benchmark(context.Background(), nil, "", BenchmarkInput{Snapshot: storedSnapshot, StartMS: 1, EndMS: 2000})
	// the snapshot parses (it has no markets, so the error is about markets, not about the removed keys)
	if err == nil || strings.Contains(err.Error(), "not a configuration key") || strings.Contains(err.Error(), "no longer") {
		t.Fatalf("benchmark rejected the stored snapshot for its removed keys: %v", err)
	}
}
