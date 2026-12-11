package orm

import (
	"context"
	"testing"
)

func TestEnsureTimescaleCompressionSkipsQuestDB(t *testing.T) {
	oldQuestDB := IsQuestDB
	IsQuestDB = true
	t.Cleanup(func() { IsQuestDB = oldQuestDB })

	if err := EnsureTimescaleCompression(context.Background()); err != nil {
		t.Fatalf("expected QuestDB compression check to be skipped: %v", err)
	}
}

// The crypto family keeps the delays the former kline tables had; every family table has a policy (see
// TestBarTableDDLPerFamily for the other families).
func TestCompressionPolicies(t *testing.T) {
	want := map[string]int64{
		"bar_crypto_1m":  5_184_000_000,
		"bar_crypto_5m":  5_184_000_000,
		"bar_crypto_15m": 7_776_000_000,
		"bar_crypto_1h":  15_552_000_000,
		"bar_crypto_1d":  94_608_000_000,
	}
	seen := 0
	for _, policy := range compressionPolicies {
		if !IsBarTable(policy.table) || policy.compressAfter <= 0 {
			t.Fatalf("unexpected compression policy %+v", policy)
		}
		if after, ok := want[policy.table]; ok {
			seen++
			if policy.compressAfter != after {
				t.Fatalf("unexpected compression policy for %s: %d", policy.table, policy.compressAfter)
			}
		}
	}
	if seen != len(want) || len(compressionPolicies) != len(StoredBarTables()) {
		t.Fatalf("compression policies cover %d crypto tables of %d and %d tables of %d", seen, len(want), len(compressionPolicies), len(StoredBarTables()))
	}
}

func TestIsBanbotNowFunc(t *testing.T) {
	for _, name := range []string{"banbot_now_ms", "public.banbot_now_ms", `"public"."banbot_now_ms"`} {
		if !isBanbotNowFunc(name) {
			t.Fatalf("expected %q to be recognized", name)
		}
	}
	if isBanbotNowFunc("public.other_now_ms") {
		t.Fatal("unexpected integer_now function match")
	}
}
