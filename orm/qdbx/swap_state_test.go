package qdbx

import (
	"context"
	"strings"
	"testing"
)

func TestClassifySwapState(t *testing.T) {
	tests := []struct {
		source, temp, backup bool
		want                 swapState
	}{
		{true, true, false, swapSourceTemp},
		{false, true, true, swapTempBackup},
		{true, false, true, swapSourceBackup},
		{false, false, true, swapBackupOnly},
		{false, true, false, swapTempOnly},
		{true, false, false, swapSourceOnly},
		{true, true, true, swapStateImpossible},
		{false, false, false, swapStateAmbiguous},
	}
	for _, tc := range tests {
		if got := classifySwapState(tc.source, tc.temp, tc.backup); got != tc.want {
			t.Errorf("classifySwapState(%t,%t,%t) = %d, want %d", tc.source, tc.temp, tc.backup, got, tc.want)
		}
	}
}

// TestSwapperReconcileNeverDestroysWhenNothingVerifies: a reconcile whose verification reads all mismatch must not
// issue any DROP or RENAME, whichever table-state case it is in, and must keep the recovery intent.
func TestSwapperReconcileNeverDestroysWhenNothingVerifies(t *testing.T) {
	type tables struct{ source, temp, backup bool }
	for name, exist := range map[string]tables{
		"source+temp":   {source: true, temp: true},
		"temp+backup":   {temp: true, backup: true},
		"source+backup": {source: true, backup: true},
		"backup":        {backup: true},
		"temp":          {temp: true},
		"source":        {source: true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newSwapHarness(t)
			h.saveIntent()
			h.exists = map[string]bool{"source": exist.source, "tmp": exist.temp, "backup": exist.backup}
			h.badRead["source"], h.badRead["tmp"], h.badRead["backup"] = true, true, true
			if err := h.swapper.Reconcile(context.Background(), h.db(), "source"); err == nil {
				t.Fatal("reconcile of unverifiable tables succeeded")
			}
			for _, sql := range h.log {
				if strings.HasPrefix(sql, "DROP") || strings.HasPrefix(sql, "RENAME") {
					t.Fatalf("destructive statement %q issued without a verified table: %v", sql, h.log)
				}
			}
			if !h.intents.Pending("source") {
				t.Fatal("failed reconcile cleared the recovery intent")
			}
		})
	}
}
