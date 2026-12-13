package calendar

const (
	unitDay = iota
	unitWeek
	unitMonth
)

// tfUnit classifies a timeframe of one day or more. Timeframe seconds follow the fixed-length convention
// (1d = 86400, 1w = 7d, 1M = 30d, 1Q = 90d, 1y = 365d): a multiple of 365 days is that many years (12 months
// each), else a multiple of 30 days is that many months, else a multiple of 7 days is that many weeks, else it
// is a number of trading days.
func tfUnit(tfSecs int) (unit, k int, ok bool) {
	if tfSecs < secsDay || tfSecs%secsDay != 0 {
		return 0, 0, false
	}
	d := tfSecs / secsDay
	switch {
	case d%365 == 0:
		return unitMonth, d / 365 * 12, true
	case d%30 == 0:
		return unitMonth, d / 30, true
	case d%7 == 0:
		return unitWeek, d / 7, true
	}
	return unitDay, d, true
}

// tfIndex is the per-timeframe bucket numbering of a calendar: buckets are numbered 0.. in time order.
type tfIndex struct {
	tf       int
	tfMS     int64
	intraday bool
	prefix   []int64 // intraday: number of buckets before day i, len(days)+1
	ord      []int32 // day-level: bucket of day i
	first    []int32 // day-level: first day of bucket g, len(buckets)+1
	gA, gB   int     // day-level: buckets gA..gB are complete (their whole calendar period is covered)
}

// index returns the bucket numbering of a timeframe, building it on first use. nil when tfSecs is not a
// supported timeframe.
func (c *Calendar) index(tfSecs int) *tfIndex {
	if p := c.idx.Load(); p != nil {
		for _, x := range *p {
			if x.tf == tfSecs {
				return x
			}
		}
	}
	return c.buildIndex(tfSecs)
}

func (c *Calendar) buildIndex(tfSecs int) *tfIndex {
	if tfSecs <= 0 || (tfSecs >= secsDay && tfSecs%secsDay != 0) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var old []*tfIndex
	if p := c.idx.Load(); p != nil {
		old = *p
		for _, x := range old {
			if x.tf == tfSecs {
				return x
			}
		}
	}
	n := len(c.days)
	x := &tfIndex{tf: tfSecs, tfMS: int64(tfSecs) * 1000, intraday: tfSecs < secsDay}
	if x.intraday {
		x.prefix = make([]int64, n+1)
		for i := 0; i < n; i++ {
			x.prefix[i+1] = x.prefix[i] + ceilDiv(int64(c.segs[c.daySeg[i]].total), x.tfMS)
		}
	} else {
		c.buildGroups(x)
	}
	list := make([]*tfIndex, len(old), len(old)+1)
	copy(list, old)
	list = append(list, x)
	c.idx.Store(&list)
	return x
}

// buildGroups groups trading days into the buckets of a day-level timeframe and marks which are complete.
func (c *Calendar) buildGroups(x *tfIndex) {
	unit, k, _ := tfUnit(x.tf)
	n := len(c.days)
	x.ord = make([]int32, n)
	var keys []int64
	var complete []bool
	yearFirst, year := 0, 0
	for i := 0; i < n; i++ {
		z := int(c.dayZ[i])
		y, m, _ := civil(z)
		var key int64
		switch unit {
		case unitWeek:
			key = floorDiv(int64(weekSeq(z)), int64(k))
		case unitMonth:
			key = floorDiv(int64(y*12+m-1), int64(k))
		default:
			if i == 0 || y != year {
				yearFirst, year = i, y
			}
			key = int64(y)<<32 | int64((i-yearFirst)/k)
		}
		if i == 0 || key != keys[len(keys)-1] {
			keys = append(keys, key)
			x.first = append(x.first, int32(i))
		}
		x.ord[i] = int32(len(keys) - 1)
	}
	x.first = append(x.first, int32(n))
	complete = make([]bool, len(keys))
	for g, key := range keys {
		f, l := int(x.first[g]), int(x.first[g+1])-1
		var pStart, pEnd int
		switch unit {
		case unitWeek:
			pStart = int(key)*k*7 + 4
			pEnd = pStart + 7*k - 1
		case unitMonth:
			ms := int(key) * k
			pStart = monthStart(ms)
			pEnd = monthStart(ms+k) - 1
		default:
			// Multi-day buckets count trading days from the first one of the year, so the year must be
			// covered from its start; the last bucket of a year may be short.
			y := int(key >> 32)
			pStart = epochDay(y, 1, 1)
			pEnd = int(c.dayZ[l])
			if l-f+1 < k {
				pEnd = epochDay(y, 12, 31)
			}
		}
		complete[g] = (unit == unitDay && k == 1) || (pStart >= c.covFrom && pEnd <= c.covTo)
	}
	x.gA, x.gB = 1, 0
	for g, ok := range complete {
		if ok {
			if x.gA > x.gB {
				x.gA = g
			}
			x.gB = g
		}
	}
}

// monthStart returns the epoch day of the first day of month number ms (year*12 + month-1).
func monthStart(ms int) int {
	y := int(floorDiv(int64(ms), 12))
	return epochDay(y, ms-y*12+1, 1)
}

func (x *tfIndex) count() int {
	if x.intraday {
		return int(x.prefix[len(x.prefix)-1])
	}
	return len(x.first) - 1
}

// headKnown reports whether every bucket that could start at or after ts is known.
func (c *Calendar) headKnown(x *tfIndex, ts int64) bool {
	if x.intraday {
		return true
	}
	return x.gA <= x.gB && (x.gA == 0 || ts > c.dayMid[x.first[x.gA]-1])
}

// tailKnown reports whether every bucket that could end at or before ts is known.
func (c *Calendar) tailKnown(x *tfIndex, ts int64) bool {
	if x.intraday {
		return true
	}
	return x.gA <= x.gB && (x.gB == x.count()-1 || ts < c.dayEnd[x.first[x.gB+1]])
}

// inDay reports whether ts, for which segAfter returned i, is inside the trading day of seg i: in or after its
// first bar-forming session, or after its local midnight.
func (c *Calendar) inDay(i int, ts int64) bool {
	s := &c.segs[i]
	return ts >= s.start || ts >= c.dayMid[s.day] || (i > 0 && c.segs[i-1].day == s.day)
}

// locate returns the number of buckets that end at or before ts, which is also the number of the bucket that
// contains ts when inside is true.
func (c *Calendar) locate(x *tfIndex, ts int64) (ord int, inside bool) {
	i := c.segAfter(ts)
	if i >= len(c.segs) {
		return x.count(), false
	}
	s := &c.segs[i]
	if x.intraday {
		off := int64(s.cum)
		if ts > s.start {
			off += ts - s.start
		}
		return int(x.prefix[s.day] + off/x.tfMS), ts >= s.start
	}
	d := s.day
	g := x.ord[d]
	return int(g), c.inDay(i, ts) || (d > 0 && x.ord[d-1] == g)
}

// startsBefore returns the number of buckets whose start is before ts.
func (c *Calendar) startsBefore(x *tfIndex, ts int64) int {
	if x.intraday {
		i := c.segAfter(ts)
		if i >= len(c.segs) {
			return x.count()
		}
		s := &c.segs[i]
		off := int64(s.cum)
		if ts > s.start {
			off += ts - s.start
		}
		return int(x.prefix[s.day] + ceilDiv(off, x.tfMS))
	}
	lo, hi := 0, len(c.dayMid)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if c.dayMid[m] < ts {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo == 0 {
		return 0
	}
	return int(x.ord[lo-1]) + 1
}

// byOrd returns bucket number ord.
func (c *Calendar) byOrd(x *tfIndex, ord int) (start, end int64, ok bool) {
	if ord < 0 || ord >= x.count() {
		return 0, 0, false
	}
	if !x.intraday {
		if ord < x.gA || ord > x.gB {
			return 0, 0, false
		}
		return c.dayMid[x.first[ord]], c.dayEnd[x.first[ord+1]-1], true
	}
	lo, hi := 0, len(c.days)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if x.prefix[m+1] <= int64(ord) {
			lo = m + 1
		} else {
			hi = m
		}
	}
	j := int(c.daySeg[lo])
	bs := (int64(ord) - x.prefix[lo]) * x.tfMS
	be := min(bs+x.tfMS, int64(c.segs[j].total))
	for int64(c.segs[j].cum)+c.segs[j].end-c.segs[j].start <= bs {
		j++
	}
	start = c.segs[j].start + bs - int64(c.segs[j].cum)
	for int64(c.segs[j].cum)+c.segs[j].end-c.segs[j].start < be {
		j++
	}
	return start, c.segs[j].start + be - int64(c.segs[j].cum), true
}
