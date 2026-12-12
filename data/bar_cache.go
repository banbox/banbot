package data

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// BarWindowCache is a read-only cache of decoded history windows shared by the back-tests of one trial run (hyper
// optimization, research): every trial replays the same (instrument, timeframe, range) windows, so each window is
// read from storage and decoded once.
//
// Values model: cached rows are ordinary *orm.DataSeries whose Values maps are never modified after they enter the
// cache. A reader never receives the cached rows themselves: Load hands out a shallow copy of every row (struct
// copy, Values map shared and read-only), because the feeder stamps Ins/Sid/IsWarmUp on the rows it replays and the
// rows of two concurrent trials must not alias. Everything downstream of the loader (adjustment, aggregation,
// callbacks) already clones a row before changing its Values.
//
// Concurrent loads of the same window run the loader once (the other callers wait for it). Windows beyond the
// byte budget are returned uncached.
type BarWindowCache struct {
	mu      sync.Mutex
	entries map[string]*barWindow
	budget  int64
	used    int64

	hits, misses, bypass atomic.Int64
}

type barWindow struct {
	ready chan struct{}
	rows  []*orm.DataSeries
	err   *errs.Error
}

// DefaultBarCacheBytes is the byte budget of NewBarWindowCache(0).
const DefaultBarCacheBytes = int64(2) << 30

// NewBarWindowCache creates a cache holding at most budget bytes of decoded rows (<=0: DefaultBarCacheBytes).
func NewBarWindowCache(budget int64) *BarWindowCache {
	if budget <= 0 {
		budget = DefaultBarCacheBytes
	}
	return &BarWindowCache{entries: make(map[string]*barWindow), budget: budget}
}

// BarWindowKey names one window read: what the loader asks storage for.
type BarWindowKey struct {
	Sid        int32
	TF         string
	Fields     []string
	From, To   int64
	Limit      int
	Unfinished bool
	// Variant separates reads of the same range that differ in how they are served (physical bars, auto fetch).
	Variant string
}

func (k BarWindowKey) String() string {
	var b strings.Builder
	b.WriteString(strconv.Itoa(int(k.Sid)))
	b.WriteByte('|')
	b.WriteString(k.TF)
	b.WriteByte('|')
	b.WriteString(strings.Join(k.Fields, ","))
	b.WriteByte('|')
	b.WriteString(strconv.FormatInt(k.From, 10))
	b.WriteByte('|')
	b.WriteString(strconv.FormatInt(k.To, 10))
	b.WriteByte('|')
	b.WriteString(strconv.Itoa(k.Limit))
	if k.Unfinished {
		b.WriteString("|u")
	}
	b.WriteByte('|')
	b.WriteString(k.Variant)
	return b.String()
}

// Load returns a private copy of the window, reading it with load on a miss.
func (c *BarWindowCache) Load(key BarWindowKey, load func() ([]*orm.DataSeries, *errs.Error)) ([]*orm.DataSeries, *errs.Error) {
	id := key.String()
	c.mu.Lock()
	if w := c.entries[id]; w != nil {
		c.mu.Unlock()
		<-w.ready
		if w.err != nil {
			// a failed read is not cached: the caller reads again on its own
			c.bypass.Add(1)
			return load()
		}
		c.hits.Add(1)
		return copyWindow(w.rows), nil
	}
	if c.used >= c.budget {
		c.mu.Unlock()
		c.bypass.Add(1)
		return load()
	}
	w := &barWindow{ready: make(chan struct{})}
	c.entries[id] = w
	c.mu.Unlock()

	c.misses.Add(1)
	rows, err := load()
	var size int64
	if err == nil {
		for _, row := range rows {
			if n, sizeErr := orm.DataSeriesBytes(row); sizeErr == nil {
				size += n
			}
		}
	}
	c.mu.Lock()
	if err != nil {
		delete(c.entries, id)
	} else {
		c.used += size
	}
	c.mu.Unlock()
	if err != nil {
		w.err = err
		close(w.ready)
		return nil, err
	}
	// the loader's rows become the cached rows; the caller gets its own copy
	w.rows = rows
	close(w.ready)
	return copyWindow(rows), nil
}

// Stats reports cache hits, misses (reads from storage) and bypasses (budget exceeded or failed read).
func (c *BarWindowCache) Stats() (hits, misses, bypass int64) {
	return c.hits.Load(), c.misses.Load(), c.bypass.Load()
}

// Bytes is the decoded size held by the cache.
func (c *BarWindowCache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

// copyWindow returns the rows as private structs: one backing array and one pointer slice.
func copyWindow(rows []*orm.DataSeries) []*orm.DataSeries {
	if len(rows) == 0 {
		return rows
	}
	backing := make([]orm.DataSeries, len(rows))
	out := make([]*orm.DataSeries, len(rows))
	for i, row := range rows {
		if row == nil {
			continue
		}
		backing[i] = *row
		out[i] = &backing[i]
	}
	return out
}

// barCacheRef is shared by a dependency set and all its per-market views.
type barCacheRef struct {
	cache atomic.Pointer[BarWindowCache]
}

// SetBarCache installs the history window cache of the runtime (nil removes it). Back-test replay and warm-up
// reads of the runtime go through it.
func (d *RuntimeDeps) SetBarCache(cache *BarWindowCache) {
	if d != nil && d.barCache != nil {
		d.barCache.cache.Store(cache)
	}
}

func (d *RuntimeDeps) windowCache() *BarWindowCache {
	if d == nil || d.barCache == nil {
		return nil
	}
	return d.barCache.cache.Load()
}
