package account

import (
	"cmp"
	exacct "github.com/banbox/banbot/execution/account"
	"math"
	"slices"
	"sync"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// MetricsOf is the one conversion from an execution valuation (execution/account.Valuation: a SharedAccount or Hub
// snapshot) to the strategy-facing metrics. peak is the high-water mark the caller tracks (0: none).
func MetricsOf(v exacct.Valuation, peak float64) strat.AccountMetrics {
	if !v.Valid {
		return strat.AccountMetrics{Stale: v.Stale}
	}
	return strat.AccountMetrics{Equity: v.Equity, Available: v.Available, Peak: peak, Valid: true,
		Stale: v.Stale, PriceAtMS: v.PriceAtMS}
}

// walletMetrics values a wallet-backed account from its wallet and the account's open orders.
func (a *Account) walletMetrics() strat.AccountMetrics {
	wallet := a.Wallet
	if a.open == nil || wallet == nil || len(wallet.Items) == 0 {
		return strat.AccountMetrics{}
	}
	open, synced := a.open.OpenOrdersOf(a.Name)
	return wallet.AccountMetrics(open, synced)
}

func SnapshotOpenOrdersSlice(openOds map[int64]*ormo.InOutOrder) []*ormo.InOutOrder {
	if len(openOds) == 0 {
		return nil
	}
	return AppendOpenOrders(make([]*ormo.InOutOrder, 0, len(openOds)), openOds)
}

func AppendOpenOrders(dst []*ormo.InOutOrder, openOds map[int64]*ormo.InOutOrder) []*ormo.InOutOrder {
	for _, od := range openOds {
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			dst = append(dst, od)
		}
	}
	return dst
}

func sumOpenContractProfits(orders []*ormo.InOutOrder) float64 {
	return sumOpenContractProfitsWith(nil, orders)
}

// sumOpenContractProfitsWith adds the profits of the live orders in ascending order ID (a stable float sum order).
// cache, when non-nil, remembers the ID order of the previous call so an unchanged order set is not sorted again.
func sumOpenContractProfitsWith(cache *IdOrderCache, orders []*ormo.InOutOrder) float64 {
	if len(orders) == 0 {
		return 0
	}
	var scratch [32]*ormo.InOutOrder
	live := scratch[:0]
	if len(orders) > len(scratch) {
		live = make([]*ormo.InOutOrder, 0, len(orders))
	}
	for _, od := range orders {
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			live = append(live, od)
		}
	}
	var sum float64
	add := func(sorted []*ormo.InOutOrder) {
		for _, od := range sorted {
			if !math.IsNaN(od.Profit) && !math.IsInf(od.Profit, 0) {
				sum += od.Profit
			}
		}
	}
	if cache == nil {
		slices.SortFunc(live, func(a, b *ormo.InOutOrder) int { return cmp.Compare(a.ID, b.ID) })
		add(live)
		return sum
	}
	cache.WithSorted(live, add)
	return sum
}

// idOrderCache returns orders sorted by ID, remembering the previous sorted result. A call whose order set is
// identical to the previous one (same order objects, any input order) is answered with a binary search per order
// instead of a sort. It only trusts the cache when all IDs are distinct, so the result always equals what
// sorting the input by ID returns.
type IdOrderCache struct {
	mu   sync.Mutex
	ods  []*ormo.InOutOrder
	tmp  []*ormo.InOutOrder
	ids  []int64
	seen []bool
	// in/inIDs are the last input (pointer and ID per position) that produced ods; an identical input needs no search.
	in    []*ormo.InOutOrder
	inIDs []int64
	// scratch for patch
	addBuf []*ormo.InOutOrder
	rmIDs  []int64
	rmBuf  []*ormo.InOutOrder
}

func (c *IdOrderCache) invalidate() {
	c.ods, c.ids, c.in, c.inIDs = c.ods[:0], c.ids[:0], c.in[:0], c.inIDs[:0]
}

// idOrderPatchMax bounds how many inserted plus removed orders patch applies before falling back to a sort.
const idOrderPatchMax = 8

// patch turns the cached ID order into the order of orders when the input differs from the previous input only by
// a few inserted or removed orders (the common case bar over bar). It returns false, leaving the cache to be
// rebuilt, when the difference is larger, an ID changed, or an inserted ID is already present.
func (c *IdOrderCache) patch(orders []*ormo.InOutOrder) bool {
	old := c.in
	if len(old) == 0 {
		return false
	}
	added, rmIDs, rmBuf := c.addBuf[:0], c.rmIDs[:0], c.rmBuf[:0]
	i, j := 0, 0
	for i < len(old) && j < len(orders) {
		if old[i] == orders[j] && c.inIDs[i] == orders[j].ID {
			i++
			j++
			continue
		}
		if len(added)+len(rmBuf) >= idOrderPatchMax {
			return false
		}
		if j+1 < len(orders) && old[i] == orders[j+1] && c.inIDs[i] == orders[j+1].ID {
			added = append(added, orders[j]) // orders[j] was inserted
			j++
		} else if i+1 < len(old) && old[i+1] == orders[j] && c.inIDs[i+1] == orders[j].ID {
			rmBuf = append(rmBuf, old[i]) // old[i] was removed
			rmIDs = append(rmIDs, c.inIDs[i])
			i++
		} else {
			return false
		}
	}
	for ; i < len(old); i++ {
		rmBuf = append(rmBuf, old[i])
		rmIDs = append(rmIDs, c.inIDs[i])
	}
	added = append(added, orders[j:]...)
	c.addBuf, c.rmIDs, c.rmBuf = added, rmIDs, rmBuf
	if len(added)+len(rmBuf) > idOrderPatchMax {
		return false
	}
	for k, id := range rmIDs {
		idx, found := searchID(c.ids, id)
		if !found || c.ods[idx] != rmBuf[k] {
			c.invalidate()
			return false
		}
		c.ods = slices.Delete(c.ods, idx, idx+1)
		c.ids = slices.Delete(c.ids, idx, idx+1)
	}
	for _, od := range added {
		idx, found := searchID(c.ids, od.ID)
		if found {
			c.invalidate()
			return false
		}
		c.ods = slices.Insert(c.ods, idx, od)
		c.ids = slices.Insert(c.ids, idx, od.ID)
	}
	c.remember(orders)
	return true
}

func (c *IdOrderCache) remember(orders []*ormo.InOutOrder) {
	c.in = append(c.in[:0], orders...)
	c.inIDs = c.inIDs[:0]
	for _, od := range orders {
		c.inIDs = append(c.inIDs, od.ID)
	}
}

func (c *IdOrderCache) sameInput(orders []*ormo.InOutOrder) bool {
	if len(c.in) != len(orders) {
		return false
	}
	for i, od := range orders {
		if c.in[i] != od || c.inIDs[i] != od.ID {
			return false
		}
	}
	return true
}

// searchID finds id in the ascending ids. Order IDs of open orders are nearly consecutive, so an interpolated
// guess usually hits directly; otherwise it falls back to a binary search.
func searchID(ids []int64, id int64) (int, bool) {
	if n := len(ids); n > 8 {
		lo, hi := ids[0], ids[n-1]
		if id >= lo && id <= hi && hi > lo && uint64(hi-lo) < 1<<40 && n < 1<<20 {
			g := int((id - lo) * int64(n-1) / (hi - lo))
			if ids[g] == id {
				return g, true
			}
		}
	}
	return slices.BinarySearch(ids, id)
}

// setDiff handles an input whose order differs arbitrarily from the previous one but whose members differ by at
// most idOrderPatchMax inserted and idOrderPatchMax removed orders: the cached ID order is updated in place.
// It returns false when that does not apply (the cache is then rebuilt by the caller).
func (c *IdOrderCache) setDiff(orders []*ormo.InOutOrder) bool {
	n := len(c.ods)
	if n == 0 {
		return false
	}
	if cap(c.seen) < n {
		c.seen = make([]bool, n)
	}
	seen := c.seen[:n]
	clear(seen)
	added := c.addBuf[:0]
	next := 0 // inputs are often in nearly ascending ID order: try the following slot first
	for _, od := range orders {
		idx := next
		if idx >= n || c.ods[idx] != od || c.ids[idx] != od.ID {
			var found bool
			idx, found = searchID(c.ids, od.ID)
			if !found {
				if len(added) >= idOrderPatchMax {
					return false
				}
				added = append(added, od)
				continue
			}
			if c.ods[idx] != od {
				return false
			}
		}
		if seen[idx] {
			return false
		}
		seen[idx] = true
		next = idx + 1
	}
	c.addBuf = added
	removed := 0
	for _, ok := range seen {
		if !ok {
			removed++
		}
	}
	if removed > idOrderPatchMax {
		return false
	}
	if removed > 0 {
		w := 0
		for i := 0; i < n; i++ {
			if seen[i] {
				c.ods[w], c.ids[w] = c.ods[i], c.ids[i]
				w++
			}
		}
		clear(c.ods[w:n])
		c.ods, c.ids = c.ods[:w], c.ids[:w]
	}
	for _, od := range added {
		idx, found := searchID(c.ids, od.ID)
		if found {
			c.invalidate()
			return false
		}
		c.ods = slices.Insert(c.ods, idx, od)
		c.ids = slices.Insert(c.ids, idx, od.ID)
	}
	c.remember(orders)
	return true
}

// withSorted calls fn with the orders in ascending ID order, under the cache lock. fn must treat the slice as
// read-only and must not keep it; orders itself is never modified.
func (c *IdOrderCache) WithSorted(orders []*ormo.InOutOrder, fn func([]*ormo.InOutOrder)) {
	if len(orders) < 2 {
		fn(orders)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// Strictly ascending IDs: the sorted order is unique and equals the input.
	asc := true
	for i := 1; i < len(orders); i++ {
		if orders[i-1].ID >= orders[i].ID {
			asc = false
			break
		}
	}
	if asc {
		fn(orders)
		return
	}
	if c.sameInput(orders) {
		fn(c.ods)
		return
	}
	if c.patch(orders) {
		fn(c.ods)
		return
	}
	if c.setDiff(orders) {
		fn(c.ods)
		return
	}
	tmp := append(c.tmp[:0], orders...)
	c.tmp = tmp
	slices.SortFunc(tmp, func(a, b *ormo.InOutOrder) int { return cmp.Compare(a.ID, b.ID) })
	unique := true
	for i := 1; i < len(tmp); i++ {
		if tmp[i-1].ID == tmp[i].ID {
			unique = false
			break
		}
	}
	if unique {
		c.ods, c.tmp = tmp, c.ods
		if cap(c.ids) < len(tmp) {
			c.ids = make([]int64, len(tmp))
		}
		c.ids = c.ids[:len(tmp)]
		for i, od := range tmp {
			c.ids[i] = od.ID
		}
		c.remember(orders)
	} else {
		c.ods = c.ods[:0]
		c.ids = c.ids[:0]
		c.in = c.in[:0]
		c.inIDs = c.inIDs[:0]
	}
	fn(tmp)
}

func (w *VenueBalances) observeWalletMetrics(open []*ormo.InOutOrder, ordersSynced bool) strat.AccountMetrics {
	return w.AccountMetrics(open, ordersSynced)
}

// AccountMetrics computes the account's real-time equity, the funds free for new positions and the
// high-water mark, in the base currency.
//
// A simulated account reads them from its ledger (positions at their marks, free funds = equity less fully
// paid holdings and initial margin); while the ledger cannot be valued (a missing mark or conversion rate)
// the metrics are invalid rather than zero. A real account sums the venue's balances at the FX provider's
// rates: equity is the reported total (open profit included) and available the venue's free amount. Balances
// that were not reported by a venue add the open profit of the synced orders.
func (w *VenueBalances) AccountMetrics(open []*ormo.InOutOrder, ordersSynced bool) strat.AccountMetrics {
	return w.MetricsWith(open, ordersSynced, true)
}

// reservesPendingEntries reports the pending_entry_reserve switch: entries created but not yet filled hold their
// funds in the strategy-visible available balance.
func (w *VenueBalances) reservesPendingEntries() bool {
	if w == nil || w.runtimeConfig == nil {
		return false
	}
	cfg := w.runtimeConfig.View()
	return cfg != nil && cfg.PendingEntryReserve
}

// accountMetrics is AccountMetrics; wantAvailable false leaves Available at 0 for callers that read only the
// equity (the per-bar high-water-mark observation), which spares a second pass over the ledger's positions.
func (w *VenueBalances) MetricsWith(open []*ormo.InOutOrder, ordersSynced, wantAvailable bool) strat.AccountMetrics {
	if w == nil {
		return strat.AccountMetrics{}
	}
	var equity, available float64
	if w.ledger != nil {
		v, err := w.ledger.Value()
		if err != nil || !v.Available {
			return strat.AccountMetrics{}
		}
		equity = v.Equity.InexactFloat64() + w.ledger.withdrawnBase()
		if wantAvailable {
			available, _ = w.ledger.FreeFunds()
			if w.reservesPendingEntries() {
				// entries created but not yet filled hold their funds, so a second signal of the same bar sees what is left
				available -= w.ledger.PendingEntryNeed(open)
			}
		}
		if equity == 0 && len(open) == 0 {
			w.peakMu.Lock()
			peak := w.peakEquity
			w.peakMu.Unlock()
			if peak == 0 {
				return strat.AccountMetrics{}
			}
		}
	} else {
		if len(w.Items) == 0 {
			return strat.AccountMetrics{}
		}
		var scratch [16]string
		var cachedUPol float64
		var priced int
		var hasNonZero, reported bool
		for _, key := range sortedWalletKeys(w.Items, scratch[:0]) {
			item := w.Items[key]
			if item == nil {
				continue
			}
			cash := item.Total(false)
			item.lock.Lock()
			ava, upol := item.Available, item.UnrealizedPOL
			reported = reported || item.Reported
			item.lock.Unlock()
			if ava == 0 && cash == 0 && upol == 0 {
				continue
			}
			hasNonZero = true
			rate, ok := w.RateOf(key)
			if !ok {
				w.warnUnpriced(key)
				continue
			}
			priced++
			available += ava * rate
			equity += cash * rate
			cachedUPol += upol * rate
		}
		if priced == 0 {
			return strat.AccountMetrics{}
		}
		if cachedUPol != 0 {
			equity += cachedUPol
		} else if !reported && w.ContractMarket() && ordersSynced {
			// a venue report's cash is its total less the open profit, so there is nothing to add to it
			equity += sumOpenContractProfits(open)
		}
		if !hasNonZero && len(open) == 0 {
			return strat.AccountMetrics{}
		}
	}
	w.peakMu.Lock()
	if !math.IsNaN(equity) && !math.IsInf(equity, 0) && equity > w.peakEquity {
		w.peakEquity = equity
	}
	peak := w.peakEquity
	w.peakMu.Unlock()
	if available < 0 || math.IsNaN(available) || math.IsInf(available, 0) {
		available = 0
	}
	return MetricsOf(exacct.Valuation{Equity: equity, Available: available, Valid: true}, peak)
}
