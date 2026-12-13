package fcore

import (
	"math"
	"testing"

	"github.com/banbox/banbot/data/sector"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banexg"
)

// The built-in sector table classifies crypto bases only: a sid known to be a stock, future or other class has no
// sector (Missing) instead of being filed under "Other"; a sid without a declared class keeps the dictionary.
func TestSectorCodeOnlyClassifiesCrypto(t *testing.T) {
	spec := SnapshotSpec{
		SIDMap: map[int32]string{1: "BTC/USDT", 2: "600000", 3: "AAPL", 4: "rb2601", 5: "UNKNOWN/USDT"},
		Assets: map[int32]string{1: banexg.AssetCrypto, 2: banexg.AssetStock, 3: banexg.AssetStock, 4: banexg.AssetFuture},
	}
	snap := &Snapshot{spec: spec}
	for _, tc := range []struct {
		sid     int32
		valid   bool
		wantVal float64
	}{
		{1, true, sector.CodeL1}, {2, false, 0}, {3, false, 0}, {4, false, 0},
		{5, true, sector.CodeOther}, // no class declared: the dictionary, as before
		{9, false, 0},               // not in the snapshot
	} {
		got := evaluateSectorCode(snap, tc.sid)
		if tc.valid {
			if got.Validity != Valid || got.Value != tc.wantVal {
				t.Errorf("sid %d: %+v, want valid %v", tc.sid, got, tc.wantVal)
			}
		} else if got.Validity == Valid || !math.IsNaN(got.Value) {
			t.Errorf("sid %d: %+v, want Missing", tc.sid, got)
		}
	}
	// the asset classes derive from identity: they are not part of the snapshot content hash
	a, b := spec, spec
	b.Assets = nil
	ha, err1 := fstore.ContentHash(a)
	hb, err2 := fstore.ContentHash(b)
	if err1 != nil || err2 != nil || ha != hb {
		t.Errorf("Assets must not change the content hash: %v %v %s %s", err1, err2, ha, hb)
	}
}
