package biz

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// sumWalletMapCached must equal sumWalletMap bit for bit through any sequence of map edits.
func TestSumWalletMapCachedMatchesSorted(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	values := map[string]float64{}
	var cache []string
	for step := 0; step < 3000; step++ {
		key := fmt.Sprintf("k%d|%d", rng.Intn(40), rng.Intn(3))
		switch rng.Intn(4) {
		case 0:
			delete(values, key)
		case 1:
			if len(values) > 0 && rng.Intn(10) == 0 {
				values = map[string]float64{} // replaced map, like ItemWallet.Reset
			}
		default:
			values[key] = (rng.Float64() - 0.5) * math.Pow(10, float64(rng.Intn(18)))
		}
		got := sumWalletMapCached(values, &cache)
		want := sumWalletMap(values)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("step %d: cached %.17g != sorted %.17g", step, got, want)
		}
	}
}

// idOrderCache must hand out the same sequence as sorting the input by ID, whatever the input order, set changes
// and duplicate IDs, and never modify its input.
func TestIDOrderCacheMatchesSort(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	pool := make([]*ormo.InOutOrder, 60)
	for i := range pool {
		pool[i] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: int64(i + 1)}}
	}
	var cache idOrderCache
	var cur []*ormo.InOutOrder
	for step := 0; step < 3000; step++ {
		switch rng.Intn(5) {
		case 0:
			cur = append(cur, pool[rng.Intn(len(pool))])
		case 1:
			if len(cur) > 0 {
				i := rng.Intn(len(cur))
				cur = slices.Delete(cur, i, i+1)
			}
		case 2:
			if len(cur) > 0 && rng.Intn(20) == 0 {
				cur[rng.Intn(len(cur))].ID = int64(rng.Intn(70) + 1) // duplicate / changed IDs
			}
		}
		if rng.Intn(2) == 0 {
			rng.Shuffle(len(cur), func(i, j int) { cur[i], cur[j] = cur[j], cur[i] })
		}
		in := slices.Clone(cur)
		want := slices.Clone(cur)
		slices.SortFunc(want, func(a, b *ormo.InOutOrder) int { return int(a.ID - b.ID) })
		cache.withSorted(in, func(got []*ormo.InOutOrder) {
			if len(got) != len(want) {
				t.Fatalf("step %d: len %d != %d", step, len(got), len(want))
			}
			dup := false
			for i := range got {
				if i > 0 && got[i-1].ID == got[i].ID {
					dup = true
				}
			}
			for i := range got {
				if got[i].ID != want[i].ID || (!dup && got[i] != want[i]) {
					t.Fatalf("step %d pos %d: got id %d want id %d", step, i, got[i].ID, want[i].ID)
				}
			}
		})
		if !slices.Equal(in, cur) {
			t.Fatalf("step %d: input modified", step)
		}
	}
}
