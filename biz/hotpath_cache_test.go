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
	for seed := int64(11); seed < 31; seed++ {
		checkIDOrderCache(t, seed)
	}
}

func checkIDOrderCache(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	stride := int64(1)
	if seed%2 == 1 {
		stride = 977 // sparse IDs defeat the interpolated lookup guess
	}
	pool := make([]*ormo.InOutOrder, 60)
	for i := range pool {
		pool[i] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: int64(i+1) * stride}}
	}
	var cache idOrderCache
	var cur []*ormo.InOutOrder
	for step := 0; step < 3000; step++ {
		switch rng.Intn(5) {
		case 0:
			od := pool[rng.Intn(len(pool))]
			at := rng.Intn(len(cur) + 1) // keep the input order stable across steps so the patch path is used
			cur = slices.Insert(cur, at, od)
		case 1:
			if len(cur) > 0 {
				i := rng.Intn(len(cur))
				cur = slices.Delete(cur, i, i+1)
			}
		case 2:
			if len(cur) > 0 && rng.Intn(20) == 0 {
				cur[rng.Intn(len(cur))].ID = int64(rng.Intn(70)+1) * stride // duplicate / changed IDs
			}
		}
		if rng.Intn(8) == 0 {
			rng.Shuffle(len(cur), func(i, j int) { cur[i], cur[j] = cur[j], cur[i] })
		}
		in := slices.Clone(cur)
		want := slices.Clone(cur)
		slices.SortFunc(want, func(a, b *ormo.InOutOrder) int { return int(a.ID - b.ID) })
		cache.withSorted(in, func(got []*ormo.InOutOrder) {
			if len(got) != len(want) {
				t.Fatalf("seed %d step %d: len %d != %d", seed, step, len(got), len(want))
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

// cachedOpenOrders (cache hit, patch and full sort paths) must equal a naive (enter time, id) sort after any
// mutation of the open-order map.
func TestCachedOpenOrdersMatchesNaiveSort(t *testing.T) {
	enableStrictBacktest(t)
	fresh := func(m map[int64]*ormo.InOutOrder) []*ormo.InOutOrder {
		list := make([]*ormo.InOutOrder, 0, len(m))
		for _, od := range m {
			list = append(list, od)
		}
		slices.SortFunc(list, func(a, b *ormo.InOutOrder) int {
			if a.RealEnterMS() != b.RealEnterMS() {
				return int(a.RealEnterMS() - b.RealEnterMS())
			}
			return int(a.ID - b.ID)
		})
		return list
	}
	mgr := &OrderMgr{}
	open := map[int64]*ormo.InOutOrder{}
	var next int64 = 1
	rng := rand.New(rand.NewSource(5))
	for step := 0; step < 6000; step++ {
		switch rng.Intn(7) {
		case 0, 1:
			for n := 1 + rng.Intn(3); n > 0; n-- {
				open[next] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: next, EnterAt: int64(rng.Intn(40))}}
				next++
			}
		case 2, 3:
			for id := range open {
				delete(open, id)
				break
			}
		case 4:
			for _, od := range open {
				od.EnterAt = int64(rng.Intn(40))
				break
			}
		case 5:
			for id, od := range open {
				open[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: od.ID, EnterAt: od.EnterAt}}
				break
			}
		case 6:
			if rng.Intn(30) == 0 { // large burst: beyond the patch limit
				for n := 0; n < 20; n++ {
					open[next] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: next, EnterAt: int64(rng.Intn(40))}}
					next++
				}
			}
		}
		got, want := mgr.cachedOpenOrders(open), fresh(open)
		if len(got) != len(want) || (len(got) > 0 && !slices.Equal(got, want)) {
			t.Fatalf("step %d: cached %v != fresh %v", step, orderIDs(got), orderIDs(want))
		}
	}
}
