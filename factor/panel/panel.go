package fpanel

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/market/calendar"
)

// A panel is the materialised daily form of one field or factor for cross-sectional research: a dates x
// instruments matrix of float64.
//
// Dates are the trading days of one reference calendar and the grid time of a date is that calendar's session
// close (the END of its daily bar). Every cell holds what was known at its grid time. Instruments that trade on
// another calendar are aligned by bar END time: a cell takes the instrument's latest bar that ended at or
// before the grid time, so a market that closes later on the same date contributes its previous close. A cell
// whose instrument had no new bar since the previous grid time carries the last value and is flagged stale.
//
// Validity is the value itself: NaN means "no valid value" (nothing known yet, not stated, past a staleness
// cap). The stale mask is kept next to it, one bit per cell.
//
// Rows are stored in chunks of one calendar year of the reference calendar. A year is a stable key (appending
// dates never moves an older chunk, unlike blocks of N trading days counted from a moving start), matches how
// fundamentals arrive (a report published at P only changes dates >= P, so only the chunks reaching P are
// recomputed), and keeps one field of one chunk near 10 MB for 5000 instruments.

// PanelGrid is the row axis of a panel.
type PanelGrid struct {
	CalendarID string
	Dates      []int32 // trading dates YYYYMMDD of the reference calendar, ascending
	Times      []int64 // grid time of each date: the session close, ms
	// PrevTime is the grid time preceding Times[0] (the previous session close), used to tell whether the first
	// row's observations are new.
	PrevTime int64
}

const panelDayMS = int64(86_400_000)

// NewPanelGrid lists the trading days of the reference calendar whose session close lies in (fromMS, toMS].
// A nil or always-open calendar yields UTC days closing at the next UTC midnight.
func NewPanelGrid(calendarID string, cal *calendar.Calendar, fromMS, toMS int64) (*PanelGrid, error) {
	if toMS <= fromMS {
		return nil, errors.New("factor: panel grid needs a non-empty time range")
	}
	g := &PanelGrid{CalendarID: calendarID}
	if cal == nil || cal.Full() {
		if g.CalendarID == "" {
			g.CalendarID = calendar.FullDayID
		}
		day := fromMS / panelDayMS
		if fromMS < 0 && fromMS%panelDayMS != 0 {
			day--
		}
		first := (day + 1) * panelDayMS
		for end := first; end <= toMS; end += panelDayMS {
			date, _ := calendar.FullDay.TradingDay(end - 1)
			g.Dates = append(g.Dates, date)
			g.Times = append(g.Times, end)
		}
		g.PrevTime = first - panelDayMS
		return g, g.check()
	}
	grid := cal.Bind(86_400_000)
	if rangeStart, _ := cal.Range(); fromMS < rangeStart {
		fromMS = rangeStart
	}
	start, end, ok := grid.Bucket(fromMS)
	if !ok || end <= fromMS {
		start, end, ok = grid.NextBucket(fromMS)
	}
	for ok && end <= toMS {
		if end > fromMS {
			date, known := cal.TradingDay(end - 1)
			if !known {
				return nil, fmt.Errorf("factor: calendar %q has no trading date for the session closing at %d", calendarID, end)
			}
			g.Dates = append(g.Dates, date)
			g.Times = append(g.Times, end)
		}
		start, end, ok = grid.NextBucket(start)
	}
	if len(g.Times) > 0 {
		if _, prevEnd, found := grid.PrevBucket(g.Times[0] - 1); found && prevEnd < g.Times[0] {
			g.PrevTime = prevEnd
		} else {
			g.PrevTime = g.Times[0] - panelDayMS
		}
	}
	return g, g.check()
}

// NewPanelGridFromTimes builds a grid from explicit dates and close times (tests, custom calendars).
func NewPanelGridFromTimes(calendarID string, dates []int32, times []int64) (*PanelGrid, error) {
	g := &PanelGrid{CalendarID: calendarID, Dates: slices.Clone(dates), Times: slices.Clone(times)}
	if len(times) > 0 {
		g.PrevTime = times[0] - panelDayMS
	}
	return g, g.check()
}

func (g *PanelGrid) check() error {
	if len(g.Times) == 0 {
		return errors.New("factor: panel grid has no trading day in the range")
	}
	if len(g.Dates) != len(g.Times) {
		return errors.New("factor: panel grid dates and times differ in length")
	}
	for i := 1; i < len(g.Times); i++ {
		if g.Times[i] <= g.Times[i-1] || g.Dates[i] <= g.Dates[i-1] {
			return errors.New("factor: panel grid must be strictly ascending")
		}
	}
	return nil
}

// Len is the number of dates.
func (g *PanelGrid) Len() int { return len(g.Times) }

// prevTime is the grid time before row t.
func (g *PanelGrid) prevTime(t int) int64 {
	if t == 0 {
		return g.PrevTime
	}
	return g.Times[t-1]
}

// panelSpan is the row range [lo, hi) of one chunk.
type panelSpan struct {
	year   int
	lo, hi int
}

// spans splits the grid into chunks of one calendar year of the reference calendar.
func (g *PanelGrid) spans() []panelSpan {
	var out []panelSpan
	for i, date := range g.Dates {
		year := int(date / 10000)
		if n := len(out); n > 0 && out[n-1].year == year {
			out[n-1].hi = i + 1
			continue
		}
		out = append(out, panelSpan{year: year, lo: i, hi: i + 1})
	}
	return out
}

func hashInt64s(digest interface{ Write([]byte) (int, error) }, values []int64) {
	var buf [8]byte
	for _, v := range values {
		binary.LittleEndian.PutUint64(buf[:], uint64(v))
		digest.Write(buf[:])
	}
}

// spanIdentity identifies the rows of one chunk: calendar and the exact grid times.
func (g *PanelGrid) spanIdentity(sp panelSpan) string {
	digest := sha256.New()
	digest.Write([]byte(g.CalendarID))
	digest.Write([]byte{0})
	hashInt64s(digest, []int64{g.prevTime(sp.lo)})
	hashInt64s(digest, g.Times[sp.lo:sp.hi])
	return hex.EncodeToString(digest.Sum(nil)[:12])
}

// MajorityCalendar picks the reference calendar of a universe: the calendar id most instruments trade on, the
// smallest id on a tie. Instruments without a calendar are ignored; "" when none has one.
func MajorityCalendar(sids []int32, calendarOf func(sid int32) (id string, ok bool)) string {
	counts := make(map[string]int)
	for _, sid := range sids {
		if id, ok := calendarOf(sid); ok && id != "" {
			counts[id]++
		}
	}
	best, bestCount := "", 0
	for id, count := range counts {
		if count > bestCount || (count == bestCount && id < best) {
			best, bestCount = id, count
		}
	}
	return best
}

// PanelChunk is the rows [Lo, Hi) of a panel. Chunks are immutable once published and may be shared by panels
// and caches.
type PanelChunk struct {
	Lo, Hi int
	Data   []float64 // row-major: Data[(t-Lo)*nSid+s]
	Stale  []uint64  // bit (t-Lo)*nSid+s; nil when nothing is stale
}

func (c *PanelChunk) bytes() int { return len(c.Data)*8 + len(c.Stale)*8 }

// Panel is a dates x instruments matrix stored as year chunks.
type Panel struct {
	Name   string
	Grid   *PanelGrid
	Sids   []int32
	Chunks []*PanelChunk
	rowOf  []int32 // chunk index of each row
}

func newPanel(name string, grid *PanelGrid, sids []int32, chunks []*PanelChunk) *Panel {
	p := &Panel{Name: name, Grid: grid, Sids: sids, Chunks: chunks, rowOf: make([]int32, grid.Len())}
	for i, chunk := range chunks {
		for t := chunk.Lo; t < chunk.Hi; t++ {
			p.rowOf[t] = int32(i)
		}
	}
	return p
}

// NewPanel allocates a panel filled with NaN, chunked by year.
func NewPanel(name string, grid *PanelGrid, sids []int32) *Panel {
	spans := grid.spans()
	chunks := make([]*PanelChunk, len(spans))
	for i, sp := range spans {
		data := make([]float64, (sp.hi-sp.lo)*len(sids))
		for j := range data {
			data[j] = math.NaN()
		}
		chunks[i] = &PanelChunk{Lo: sp.lo, Hi: sp.hi, Data: data}
	}
	return newPanel(name, grid, sids, chunks)
}

// Rows and Cols are the matrix dimensions.
func (p *Panel) Rows() int { return p.Grid.Len() }
func (p *Panel) Cols() int { return len(p.Sids) }

// Row returns the cross-section of date index t, one value per instrument. It aliases the panel's storage.
func (p *Panel) Row(t int) []float64 {
	chunk := p.Chunks[p.rowOf[t]]
	n := len(p.Sids)
	off := (t - chunk.Lo) * n
	return chunk.Data[off : off+n : off+n]
}

// At returns the value at date index t for instrument index s.
func (p *Panel) At(t, s int) float64 {
	chunk := p.Chunks[p.rowOf[t]]
	return chunk.Data[(t-chunk.Lo)*len(p.Sids)+s]
}

// IsStale reports whether the cell carries a value older than the previous grid time.
func (p *Panel) IsStale(t, s int) bool {
	chunk := p.Chunks[p.rowOf[t]]
	if chunk.Stale == nil {
		return false
	}
	bit := (t-chunk.Lo)*len(p.Sids) + s
	return chunk.Stale[bit>>6]&(1<<(uint(bit)&63)) != 0
}

// SidIndex returns the column of an instrument, -1 when absent. Sids must be ascending.
func (p *Panel) SidIndex(sid int32) int {
	if i, ok := slices.BinarySearch(p.Sids, sid); ok {
		return i
	}
	return -1
}

// Bytes is the memory held by the panel's cells and masks.
func (p *Panel) Bytes() int {
	total := 0
	for _, chunk := range p.Chunks {
		total += chunk.bytes()
	}
	return total
}

func (c *PanelChunk) setStale(bit int) {
	c.Stale[bit>>6] |= 1 << (uint(bit) & 63)
}

// BarSeries is one instrument's observations keyed by bar END time, ascending.
type BarSeries struct {
	End    []int64
	Values []float64
}

// StaleRule selects when an aligned observation counts as stale.
type StaleRule uint8

const (
	// StaleByInterval flags a cell whose latest bar ended at or before the previous grid time: nothing new was
	// observed in this grid interval (the instrument's market was closed, or it did not trade).
	StaleByInterval StaleRule = iota
	// StaleBySameDate flags a cell unless its latest bar belongs to the same trading date as the grid date in the
	// instrument's own calendar. A market that closes after the reference calendar on the same date is then
	// always stale; use it when only same-date observations may count as fresh.
	StaleBySameDate
)

// AlignOptions tunes AlignBars.
type AlignOptions struct {
	Rule StaleRule
	// MaxStaleMS is the hard staleness cap: a bar that ended more than MaxStaleMS before the grid time is not
	// carried (the cell is NaN). 0 = carry without limit.
	MaxStaleMS int64
	// CalendarOf resolves an instrument's own calendar for StaleBySameDate (nil result = always open).
	CalendarOf func(sid int32) *calendar.Calendar
}

// AlignBars builds a panel from per-instrument bar series: each cell is the value of the instrument's latest
// bar with END <= grid time, flagged stale per the rule. A bar ending after the grid time never enters that
// date, whatever its date label, so a later-closing market cannot leak into the cross-section.
func AlignBars(name string, grid *PanelGrid, sids []int32, series func(sid int32) *BarSeries, opt AlignOptions) (*Panel, error) {
	p := NewPanel(name, grid, sids)
	n := len(sids)
	for _, chunk := range p.Chunks {
		chunk.Stale = make([]uint64, ((chunk.Hi-chunk.Lo)*n+63)/64)
	}
	for s, sid := range sids {
		bars := series(sid)
		if bars == nil || len(bars.End) == 0 {
			continue
		}
		if len(bars.End) != len(bars.Values) {
			return nil, fmt.Errorf("factor: bar series of sid %d has %d end times and %d values", sid, len(bars.End), len(bars.Values))
		}
		if !sort.SliceIsSorted(bars.End, func(i, j int) bool { return bars.End[i] < bars.End[j] }) {
			return nil, fmt.Errorf("factor: bar series of sid %d is not ascending by end time", sid)
		}
		var own *calendar.Calendar
		if opt.Rule == StaleBySameDate && opt.CalendarOf != nil {
			own = opt.CalendarOf(sid)
		}
		if own == nil {
			own = calendar.FullDay
		}
		next := 0 // first bar with End > grid time
		for _, chunk := range p.Chunks {
			for t := chunk.Lo; t < chunk.Hi; t++ {
				gridMS := grid.Times[t]
				for next < len(bars.End) && bars.End[next] <= gridMS {
					next++
				}
				if next == 0 {
					continue
				}
				end := bars.End[next-1]
				if opt.MaxStaleMS > 0 && gridMS-end > opt.MaxStaleMS {
					continue
				}
				value := bars.Values[next-1]
				if math.IsInf(value, 0) {
					value = math.NaN()
				}
				cell := (t-chunk.Lo)*n + s
				chunk.Data[cell] = value
				stale := end <= grid.prevTime(t)
				if opt.Rule == StaleBySameDate {
					date, ok := own.TradingDay(end - 1)
					stale = !ok || date != grid.Dates[t]
				}
				if stale {
					chunk.setStale(cell)
				}
			}
		}
	}
	return p, nil
}

// PanelFromFrames materialises one output column of a sequence of frames (Plan.Batch, a Session replay) on a
// grid: frames are matched to grid rows by GridTime, invalid values become NaN.
func PanelFromFrames(name string, grid *PanelGrid, sids []int32, frames []fcore.Frame, column string) (*Panel, error) {
	p := NewPanel(name, grid, sids)
	for _, frame := range frames {
		t, ok := slices.BinarySearch(grid.Times, frame.GridTime)
		if !ok {
			continue
		}
		values, exists := frame.Values[column]
		if !exists {
			return nil, fmt.Errorf("factor: frame at %d has no column %q", frame.GridTime, column)
		}
		row := p.Row(t)
		for s, sid := range sids {
			if v, has := values[sid]; has && v.Validity == fcore.Valid {
				row[s] = v.Value
			}
		}
	}
	return p, nil
}
