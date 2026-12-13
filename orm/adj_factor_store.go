package orm

import (
	"sync"
	"time"
)

// Continuous reports whether the line is the roll table of a continuous series: a point names a contract.
func (l *FactorLine) Continuous() bool {
	return l != nil && l.roll
}

// factorCache is a catalog's view of the stored factor lines: which instruments have points at all, and the
// lines read so far. An instrument without points costs one map lookup.
type FactorCache struct {
	Mu        sync.Mutex
	Loaded    bool
	Sids      map[int32]struct{}    // instruments with stored points, as of stamp
	Lines     map[int32]*FactorLine // nil value: no live points
	Stamp     string
	CheckedMS int64
	Gen       uint64
}

// lookup returns the cached answer for sid. due tells that the table must be probed before the cache is used.
func (c *FactorCache) Lookup(sid int32, backtest bool, nowMS int64, ttl time.Duration) (line *FactorLine, hit, due bool) {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	if !c.Loaded {
		return nil, false, true
	}
	if !backtest {
		if age := nowMS - c.CheckedMS; age >= ttl.Milliseconds() || age < 0 {
			return nil, false, true
		}
	}
	if _, ok := c.Sids[sid]; !ok {
		return nil, true, false
	}
	line, hit = c.Lines[sid]
	return line, hit, false
}

func (c *FactorCache) Reset() {
	c.Mu.Lock()
	c.Loaded, c.Sids, c.Lines, c.Stamp = false, nil, nil, ""
	c.Gen++
	c.Mu.Unlock()
}

// noteWrite records that points of sids were written through this catalog.
func (c *FactorCache) NoteWrite(sids ...int32) {
	c.Mu.Lock()
	c.Gen++
	for _, sid := range sids {
		delete(c.Lines, sid)
		if c.Loaded {
			c.Sids[sid] = struct{}{}
		}
	}
	c.Mu.Unlock()
}
