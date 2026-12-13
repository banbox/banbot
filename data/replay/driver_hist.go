package replay

import (
	"container/heap"
	"encoding/binary"
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banexg/errs"
)

// heapDriver is the back-test Driver: it keeps the feeders in a heap ordered by the end time of their next bar
// (BarPriority breaks ties) and runs the earliest one. Single threaded on purpose: every run gives the same result.
type heapDriver struct {
	Deps        *data.RuntimeDeps
	makeFeeders func() []data.IHistFeeder
	versions    chan int
	pBar        *cliui.PrgBar
	observer    HistDrainObserver
}

func (d *heapDriver) Drive() *errs.Error {
	return RunHistFeedersCore(d.Deps, d.makeFeeders, d.versions, d.pBar, d.observer)
}

/*
RunHistFeeders replays historical feeders using one explicit
runtime's clock and cancellation state.

versions: When an integer greater than the previous value is received, makeFeeders will be called to re-acquire and continue running; when a negative number is received, exit immediately

pBar: optional, used to display a progress bar
*/
func RunHistFeeders(deps *data.RuntimeDeps, makeFeeders func() []data.IHistFeeder, versions chan int, pBar *cliui.PrgBar) *errs.Error {
	return RunHistFeedersWithDrainObserver(deps, makeFeeders, versions, pBar, nil)
}

// HistDrainObserver runs after all scheduled events at visibleMS have succeeded,
// including the final timestamp. It is a replay boundary, not a universe barrier.
type HistDrainObserver func(visibleMS int64) *errs.Error

func (p *HistProvider) SetDrainObserver(observer HistDrainObserver) { p.onTimeDrained = observer }

func RunHistFeedersWithDrainObserver(deps *data.RuntimeDeps, makeFeeders func() []data.IHistFeeder, versions chan int, pBar *cliui.PrgBar, observer HistDrainObserver) *errs.Error {
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "historical feeder replay requires explicit runtime dependencies")
	}
	return RunHistFeedersCore(deps, makeFeeders, versions, pBar, observer)
}

func RunHistFeedersCore(deps *data.RuntimeDeps, makeFeeders func() []data.IHistFeeder, versions chan int, pBar *cliui.PrgBar, observer HistDrainObserver) *errs.Error {
	var lastBarMs int64
	var oldVer int
	var holds histFeederHeap
	var nextOrder uint64
	var firstInit = true
	barOrder := histBarOrderFor(deps)
	for {
		if deps.Core != nil {
			select {
			case <-deps.Core.Done():
				return nil
			default:
			}
		}
		var ver = 0
		select {
		case ver = <-versions:
			if ver < 0 {
				return nil
			}
		default:
			ver = 0
		}
		if ver > oldVer || firstInit {
			holds, nextOrder = initHistFeederHeap(makeFeeders, nextOrder, barOrder)
			oldVer = max(oldVer, ver)
			firstInit = false
		}
		if holds.Len() == 0 {
			break
		}
		item := heap.Pop(&holds).(*histFeederHeapItem)
		hold := item.feeder
		visibleMS := item.ms
		batch := hold.GetBatch()
		if batch == nil {
			break
		}
		hold.CallNext()
		batchTime := batch.TimeMS()
		lastBarMs = updateHistReplayProgress(pBar, lastBarMs, batchTime, deps)
		// 这里不要使用多个goroutine加速，反而更慢，且导致多次回测结果略微差异
		err := hold.RunBatch(batch)
		if err != nil {
			return err
		}
		item.order = nextOrder
		nextOrder++
		item.refresh()
		heap.Push(&holds, item)
		if observer != nil && holds[0].ms > visibleMS {
			if deps.Context().Err() != nil {
				return nil
			}
			if err := observer(visibleMS); err != nil {
				return err
			}
		}
	}
	return nil
}

func initHistFeederHeap(makeFeeders func() []data.IHistFeeder, nextOrder uint64, barOrder histBarOrder) (histFeederHeap, uint64) {
	feeders := makeFeeders()
	holds := make(histFeederHeap, len(feeders))
	for i, feeder := range feeders {
		holds[i] = &histFeederHeapItem{feeder: feeder, order: nextOrder, barOrder: barOrder}
		holds[i].refresh()
		nextOrder++
	}
	heap.Init(&holds)
	return holds, nextOrder
}

func updateHistReplayProgress(pBar *cliui.PrgBar, lastBarMs, batchTime int64, deps *data.RuntimeDeps) int64 {
	if batchTime <= lastBarMs {
		return lastBarMs
	}
	if pBar != nil {
		curMS := deps.TimeMS()
		if pBar.Last == 0 {
			pBar.Last = curMS
		} else if curMS > pBar.Last {
			pBarAdd := (curMS - pBar.Last) / 1000
			if pBarAdd > 0 {
				pBar.Add(int(pBarAdd))
				pBar.Last = curMS
			}
		}
	}
	return batchTime
}

type histFeederHeapItem struct {
	feeder   data.IHistFeeder
	order    uint64
	barOrder histBarOrder
	// ms and symbol cache feeder.GetNextMS()/getSymbol(). Only the feeder that was just popped and
	// advanced changes, so refresh re-reads them before the item is pushed back; Less never calls the feeder.
	ms     int64
	symbol string
	prio   uint64 // memoized BarPriority for prioMS
	prioMS int64
	prioOK bool
}

// histBarOrder selects how feeders due at the same bar time are ordered. Backtests (issue 112) use a neutral
// pseudo-random priority hash(bar time, symbol, seed) so that no symbol systematically wins limited capital;
// everything else keeps the symbol-ascending order.
type histBarOrder struct {
	hashed bool
	seed   uint64
}

func histBarOrderFor(deps *data.RuntimeDeps) histBarOrder {
	if !deps.IsBacktest() {
		return histBarOrder{}
	}
	order := histBarOrder{hashed: true}
	if cfg := deps.CfgView(); cfg != nil {
		order.seed = cfg.BTBarOrderSeed
		order.hashed = !cfg.BarOrderSymbol()
	}
	return order
}

// BarPriority is the neutral, reproducible priority of a symbol within one bar time: 64-bit FNV-1a over
// (seed, barMS, symbol). Lower value is processed first.
func BarPriority(barMS int64, symbol string, seed uint64) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], seed)
	binary.LittleEndian.PutUint64(buf[8:], uint64(barMS))
	for _, c := range buf {
		h ^= uint64(c)
		h *= prime
	}
	for i := 0; i < len(symbol); i++ {
		h ^= uint64(symbol[i])
		h *= prime
	}
	// final avalanche (FNV low bits of similar inputs are correlated)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

type histFeederHeap []*histFeederHeapItem

func (h histFeederHeap) Len() int {
	return len(h)
}

func (h histFeederHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	aMS, bMS := a.ms, b.ms
	if aMS != bMS {
		return aMS < bMS
	}
	if aMS != math.MaxInt64 {
		aSymbol, bSymbol := a.symbol, b.symbol
		if aSymbol != bSymbol {
			if a.barOrder.hashed {
				ha, hb := a.priority(aMS, aSymbol), b.priority(bMS, bSymbol)
				if ha != hb {
					return ha < hb
				}
			}
			return aSymbol < bSymbol
		}
	}
	return a.order < b.order
}

// refresh re-reads the feeder's next bar time and symbol into the cached comparison keys.
func (it *histFeederHeapItem) refresh() {
	it.ms = it.feeder.GetNextMS()
	it.symbol = it.feeder.GetSymbol()
}

// priority returns BarPriority(ms, symbol, seed), memoized per bar time: feeders
// due at the same time are compared many times while the heap is rebalanced.
func (it *histFeederHeapItem) priority(ms int64, symbol string) uint64 {
	if !it.prioOK || it.prioMS != ms {
		it.prio = BarPriority(ms, symbol, it.barOrder.seed)
		it.prioMS, it.prioOK = ms, true
	}
	return it.prio
}

func (h histFeederHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *histFeederHeap) Push(value any) {
	*h = append(*h, value.(*histFeederHeapItem))
}

func (h *histFeederHeap) Pop() any {
	old := *h
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	*h = old[:last]
	return item
}
