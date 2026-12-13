package adjust

import (
	"testing"

	"github.com/banbox/banbot/orm/storage"
)

func TestVersionedFingerprintSQL(t *testing.T) {
	if got := (&storage.QuestBackend{}).FingerprintSQL(adjFactorSpec); got != "SELECT count(), cast(max(ts) as long) FROM adj_factors_q" {
		t.Fatal(got)
	}
	if got := (&storage.PgBackend{}).FingerprintSQL(adjFactorSpec); got != "SELECT count(*)::bigint, sum(hashtext(sid::text || ':' || sub_id::text || ':' || start_ms::text || ':' || factor::text || ':' || share::text)::bigint)::bigint FROM adj_factors" {
		t.Fatal(got)
	}
}
