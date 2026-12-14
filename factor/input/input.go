package finput

import (
	"container/heap"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/internal/fsroot"
)

// HistoricalBatch groups observations by their effective visibility time.
// Quotes and funding in a batch are reconciled before ObserveBatch is called.

// Chunk is one bounded replay range, optionally backed by an archive file.
type Chunk struct {
	Path     string
	From, To int64
	// Files is the root the archive is opened through; the runner sets it from Config.Files, so that opening
	// refuses a path that leaves the data directory even if a link was swapped in after the check. The zero
	// Grant (code of this module reading a file it chose itself) opens the path directly.
	Files fsroot.Grant `json:"-" mapstructure:"-"`
}

// OpenChunk opens the archive file of the chunk. These are functions, not methods, so that the Chunk values of a
// run configuration expose no file operation to strategy code.
func OpenChunk(c Chunk) (*os.File, error) {
	if root := fsroot.RootOf(c.Files); root != nil {
		return root.Open(c.Path)
	}
	return os.Open(c.Path)
}

// OpenChunkStore loads the archive of the chunk as a version store.
func OpenChunkStore(c Chunk, maxRecords int) (*fstore.VersionStore, error) {
	file, err := OpenChunk(c)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return fstore.ReadVersionStore(file, maxRecords)
}

// Rules is the part of a run's configuration that decides which stored records an input delivers and when.
// The engine derives it from Config; inputs never see the rest of the run.
type Rules struct {
	Snapshot   fcore.SnapshotSpec
	MaxRecords int
	// AllSources delivers every stream instead of only the price, funding, settlement and clock sources.
	AllSources           bool
	SourceEventDecisions bool
	// RequiredFundingStream is set when the funding policy demands a funding stream for every perpetual SID.
	RequiredFundingStream bool
	FundingSource         string
	FactorSource          string
	FactorTimeFrame       string
	PriceSource           string
	OptionExpirySource    string
	// TerminalSettlementSource streams terminal settlements.
	TerminalSettlementSource string
	DecisionInterval         int64
	DecisionDelayMS          int64
	// Grid is the decision grid of the run (where bars of the decision timeframe close). The zero value means the
	// epoch grid anchored at each chunk's start.
	Grid fcore.GridClock
	// IsOption and IsSpot classify an instrument SID for the funding-stream checks; nil means false.
	IsOption, IsSpot func(sid int32) bool
}

type HistoricalBatch struct {
	AtMS    int64
	Records []fstore.VersionRecord
}

func historicalRecordLess(a, b *fstore.VersionRecord) bool {
	if a.EventTime != b.EventTime {
		return a.EventTime < b.EventTime
	}
	if a.Series.Sid != b.Series.Sid {
		return a.Series.Sid < b.Series.Sid
	}
	if a.Series.Source != b.Series.Source {
		return a.Series.Source < b.Series.Source
	}
	if a.Series.TimeFrame != b.Series.TimeFrame {
		return a.Series.TimeFrame < b.Series.TimeFrame
	}
	return a.Revision < b.Revision
}

func SortHistoricalRecords(rows []fstore.VersionRecord) {
	// Batches assembled cursor by cursor are usually already ordered; a strictly
	// increasing run needs no sort (no ties, so the result is the same).
	ordered := true
	for i := 1; i < len(rows); i++ {
		if !historicalRecordLess(&rows[i-1], &rows[i]) {
			ordered = false
			break
		}
	}
	if ordered {
		return
	}
	sort.Slice(rows, func(i, j int) bool { return historicalRecordLess(&rows[i], &rows[j]) })
}

// HistoricalInputFactory opens independent bounded readers. Identity includes
// immutable source metadata, storage namespace, policy and all input ranges.
type HistoricalInputFactory interface {
	Identity() string
	Ranges() []Chunk
	Open(context.Context, Rules, Chunk) (HistoricalInput, error)
}
type HistoricalInput interface {
	Next(context.Context) (HistoricalBatch, error)
	// Visible returns the latest eligible event/revision for each stream, for
	// freezing one decision. Next separately retains every raw observation.
	Visible(context.Context, int64, int64, int64) ([]fstore.VersionRecord, error)
	MaxRetainedRecords() int
	Close() error
}
type HistoricalWarmupInput interface{ WarmupFrom() int64 }

type ArchiveInput struct {
	Rows            []fstore.VersionRecord
	Batches         []HistoricalBatch
	index, retained int
	visibility      []int
	VisibleIndex    int
	Pending         archiveEvents
	Latest          map[fcore.StreamKey]int
	reception       bool
	Grid, Now       int64
	advanced        bool
	closed          bool
}

// The raw chunk is immutable and bounded. Visibility and event indexes borrow
// its records; only public batches and decision rows receive owned clones.
type archiveEvents struct {
	Rows    []fstore.VersionRecord
	indexes []int
}

func (q archiveEvents) Len() int { return len(q.indexes) }
func (q archiveEvents) Less(i, j int) bool {
	return q.Rows[q.indexes[i]].EventTime < q.Rows[q.indexes[j]].EventTime
}
func (q archiveEvents) Swap(i, j int) { q.indexes[i], q.indexes[j] = q.indexes[j], q.indexes[i] }
func (q *archiveEvents) Push(v any)   { q.indexes = append(q.indexes, v.(int)) }
func (q *archiveEvents) Pop() any {
	last := len(q.indexes) - 1
	index := q.indexes[last]
	q.indexes = q.indexes[:last]
	return index
}

func archiveStream(row fstore.VersionRecord) fcore.StreamKey {
	return fcore.StreamKey{SID: row.Series.Sid, Source: row.Series.Source, TimeFrame: row.Series.TimeFrame}
}

func newerArchiveRecord(row, old fstore.VersionRecord) bool {
	return row.EventTime > old.EventTime || row.EventTime == old.EventTime && row.Revision > old.Revision
}

func OpenArchiveInput(ctx context.Context, c Rules, chunk Chunk) (HistoricalInput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	store, err := OpenChunkStore(chunk, c.MaxRecords)
	if err != nil {
		return nil, err
	}
	rows, err := store.Records()
	if err != nil {
		return nil, err
	}
	input := &ArchiveInput{Rows: rows, retained: len(rows), reception: c.Snapshot.ReplayTime != 0,
		Latest: map[fcore.StreamKey]int{}, Pending: archiveEvents{Rows: rows}}
	input.visibility = make([]int, len(rows))
	for i := range rows {
		input.visibility[i] = i
	}
	sort.Slice(input.visibility, func(i, j int) bool {
		return input.visibleAt(rows[input.visibility[i]]) < input.visibleAt(rows[input.visibility[j]])
	})
	groups := map[int64][]fstore.VersionRecord{}
	funding := map[int32]bool{}
	all := c.AllSources
	for _, r := range rows {
		if r.Series.Source == c.FundingSource && c.RequiredFundingStream {
			if c.isOption(r.Series.Sid) {
				return nil, errors.New("runner: option SID cannot have a perpetual funding stream")
			}
			if c.isSpot(r.Series.Sid) {
				return nil, errors.New("runner: spot SID cannot have a perpetual funding stream")
			}
		}
		clockSource := c.SourceEventDecisions && r.Series.Source == c.FactorSource && r.Series.TimeFrame == c.FactorTimeFrame
		if !all && !clockSource && r.Series.Source != c.PriceSource && r.Series.Source != c.FundingSource && r.Series.Source != c.OptionExpirySource && r.Series.Source != c.TerminalSettlementSource {
			continue
		}
		at := max(r.EventTime, r.AvailableAt)
		if receiptScheduledSource(c, r.Series.Source) {
			at = max(at, r.IngestedAt)
		}
		if at < chunk.From || at > chunk.To {
			continue
		}
		groups[at] = append(groups[at], r)
		if r.Series.Source == c.FundingSource {
			funding[r.Series.Sid] = true
		}
	}
	if c.RequiredFundingStream {
		for _, sid := range c.Snapshot.Universe.Investable {
			if c.isOption(sid) || c.isSpot(sid) {
				continue
			}
			if !funding[sid] {
				return nil, errors.New("runner: funding stream missing SID in chunk")
			}
		}
	}
	for at, records := range groups {
		input.Batches = append(input.Batches, HistoricalBatch{at, records})
	}
	sort.Slice(input.Batches, func(i, j int) bool { return input.Batches[i].AtMS < input.Batches[j].AtMS })
	return input, nil
}

// Execution and settlement streams must be delivered at observable receipt even when the
// general replay policy uses publication clocks. Source-event decisions also
// consume receipt clocks. This policy applies to archive and paged inputs.
func receiptScheduledSource(c Rules, source string) bool {
	return c.Snapshot.ReplayTime != 0 || c.SourceEventDecisions ||
		(c.PriceSource != "" && source == c.PriceSource) ||
		(c.RequiredFundingStream && c.FundingSource != "" && source == c.FundingSource) ||
		(c.OptionExpirySource != "" && source == c.OptionExpirySource) ||
		(c.TerminalSettlementSource != "" && source == c.TerminalSettlementSource)
}
func (a *ArchiveInput) Next(ctx context.Context) (HistoricalBatch, error) {
	if err := ctx.Err(); err != nil {
		return HistoricalBatch{}, err
	}
	if a.closed {
		return HistoricalBatch{}, errors.New("runner: archive input closed")
	}
	if a.index == len(a.Batches) {
		return HistoricalBatch{}, io.EOF
	}
	batch := a.Batches[a.index]
	// Callback mutation must not alter the indexed archive used by decisions.
	owned := make([]fstore.VersionRecord, len(batch.Records))
	for i, record := range batch.Records {
		clone, err := fstore.CloneVersionRecord(record)
		if err != nil {
			return HistoricalBatch{}, err
		}
		owned[i] = clone
	}
	a.Batches[a.index] = HistoricalBatch{}
	a.index++
	batch.Records = owned
	return batch, nil
}

func (a *ArchiveInput) visibleAt(row fstore.VersionRecord) int64 {
	// The decision barrier always requires local reception by now, including
	// publication replay. Select after that gate so an unreceived newer event
	// cannot hide the older observation that the barrier would still accept.
	return max(row.AvailableAt, row.IngestedAt)
}

func (a *ArchiveInput) Visible(ctx context.Context, grid, now, replay int64) ([]fstore.VersionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.closed {
		return nil, errors.New("runner: archive input closed")
	}
	selected := a.Latest
	// Replay advances both publication and reception to now. Independent or
	// backward cutoffs remain valid queries, but never rewind the live cursor.
	aligned := !a.reception && replay == 0 || a.reception && replay == now
	if !aligned || a.advanced && (grid < a.Grid || now < a.Now) {
		selected = map[fcore.StreamKey]int{}
		for i, row := range a.Rows {
			if row.EventTime < 0 || row.EventTime > grid || row.AvailableAt > now || row.IngestedAt > now || replay != 0 && row.IngestedAt > replay {
				continue
			}
			key := archiveStream(row)
			if previous, exists := selected[key]; !exists || newerArchiveRecord(row, a.Rows[previous]) {
				selected[key] = i
			}
		}
	} else {
		for a.VisibleIndex < len(a.visibility) {
			i := a.visibility[a.VisibleIndex]
			if a.visibleAt(a.Rows[i]) > now {
				break
			}
			heap.Push(&a.Pending, i)
			a.VisibleIndex++
		}
		for a.Pending.Len() > 0 && a.Rows[a.Pending.indexes[0]].EventTime <= grid {
			i := heap.Pop(&a.Pending).(int)
			row := a.Rows[i]
			if row.EventTime < 0 {
				continue
			}
			key := archiveStream(row)
			if previous, exists := selected[key]; !exists || newerArchiveRecord(row, a.Rows[previous]) {
				selected[key] = i
			}
		}
		a.Grid, a.Now, a.advanced = grid, now, true
	}
	result := make([]fstore.VersionRecord, 0, len(selected))
	for _, i := range selected {
		clone, err := fstore.CloneVersionRecord(a.Rows[i])
		if err != nil {
			return nil, err
		}
		result = append(result, clone)
	}
	SortHistoricalRecords(result)
	return result, nil
}
func (a *ArchiveInput) MaxRetainedRecords() int { return a.retained }
func (a *ArchiveInput) Close() error {
	a.closed = true
	a.Rows, a.Batches, a.visibility, a.Latest = nil, nil, nil, nil
	a.Pending = archiveEvents{}
	return nil
}

// replayInput merges source batches and decision grids without materializing
// the historical timeline. Its only lookahead is one bounded source batch.
type replayInput struct {
	input               HistoricalInput
	next                HistoricalBatch
	loaded, ended       bool
	decision, last, end int64
	sourceEvents        bool
	clock               fcore.GridClock // the decision grid
	delay               int64
}

func NewReplayInput(input HistoricalInput, c Rules, chunk Chunk) *replayInput {
	from := chunk.From
	clock := c.Grid
	if clock.Interval() <= 0 {
		clock = fcore.EpochClock(c.DecisionInterval, chunk.From)
	}
	if warmup, ok := input.(HistoricalWarmupInput); ok && warmup.WarmupFrom() < from {
		lookback := from - warmup.WarmupFrom()
		steps := lookback / c.DecisionInterval
		if lookback%c.DecisionInterval != 0 {
			steps++
		}
		if clock.Session() {
			if back, ok := clock.Back(from, int(steps)); ok {
				from = back
			}
		} else if steps <= from/c.DecisionInterval {
			from -= steps * c.DecisionInterval
		}
	}
	// decisions fall on the grid: the first grid time at or after the start, then one bar after another
	next := int64(math.MaxInt64)
	if first := clock.Next(from - 1); first <= math.MaxInt64-c.DecisionDelayMS {
		next = first + c.DecisionDelayMS
	}
	if c.SourceEventDecisions {
		next = math.MaxInt64
	}
	return &replayInput{input: input, decision: next, end: chunk.To, last: -1, sourceEvents: c.SourceEventDecisions, clock: clock, delay: c.DecisionDelayMS}
}
func (r *replayInput) Next(ctx context.Context) (HistoricalBatch, error) {
	if !r.loaded && !r.ended {
		next, err := r.input.Next(ctx)
		if errors.Is(err, io.EOF) {
			r.ended = true
		} else if err != nil {
			return HistoricalBatch{}, err
		} else {
			if next.AtMS <= r.last {
				return HistoricalBatch{}, errors.New("runner: historical batches must be strictly ordered")
			}
			r.next = next
			r.loaded = true
		}
	}
	at := r.decision
	if at > r.end {
		at = math.MaxInt64
	}
	if r.loaded {
		at = min(at, r.next.AtMS)
	}
	if at == math.MaxInt64 {
		return HistoricalBatch{}, io.EOF
	}
	result := HistoricalBatch{AtMS: at}
	if r.loaded && r.next.AtMS == at {
		result.Records = r.next.Records
		r.loaded = false
		r.last = at
	}
	if !r.sourceEvents && r.decision == at {
		if grid := r.clock.Next(at - r.delay); grid > math.MaxInt64-r.delay {
			r.decision = math.MaxInt64
		} else {
			r.decision = grid + r.delay
		}
	}
	return result, nil
}

func (r Rules) isOption(sid int32) bool { return r.IsOption != nil && r.IsOption(sid) }
func (r Rules) isSpot(sid int32) bool   { return r.IsSpot != nil && r.IsSpot(sid) }
