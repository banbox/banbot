package finput

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"io"
	"math"
	"sort"
	"sync"

	fcore "github.com/banbox/banbot/factor/core"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
)

// Cleanup plan: feed paged storage through the existing replay loop, preserving
// arbitrary Values and specialized readers, with explicit visibility policy.
type StorageStream struct {
	Subscription              orm.Subscription
	WarmupStartMS             int64
	SourceVersion, SchemaHash string
}
type StorageInputOptions struct {
	Namespace, PITPolicy   string
	FromMS, ToMS           int64
	PageRows, PrefetchRows int
	// PrefetchConcurrency bounds simultaneous background page reads across every
	// input opened from the factory (each holds one database connection). 0 selects
	// DefaultPrefetchConcurrency.
	PrefetchConcurrency int
	Streams             []StorageStream
	// OwnedPages declares that QueryPage returns freshly decoded rows that
	// nothing else references (true for the database K-line reader). Their Values
	// maps are then adopted instead of copied when every value is a basic scalar;
	// replay results are unchanged.
	OwnedPages bool
	// QueryPage must tolerate concurrent calls for K-line streams (read-ahead).
	QueryPage    func(context.Context, orm.Subscription, int64, int64, int) ([]*orm.DataSeries, error)
	VersionPages VersionPageFactory
}

// VersionPageFactory is an explicit PIT-capable storage adapter. It must return
// all immutable revisions in effective visibility order, preserving publication
// and reception timestamps. Latest-value SQL tables do not satisfy this contract.
type VersionPageFactory interface {
	Identity() string
	Open(context.Context, StorageStream, int64, int64, bool) (VersionPageReader, error)
}
type VersionPageReader interface {
	NextPage(context.Context, int) ([]fstore.VersionRecord, error)
	Close() error
}
type StorageInputFactory struct {
	Options  StorageInputOptions
	identity string
	// psem is shared by all inputs of this factory so the bound holds per process
	// even when several strategies replay in lockstep.
	psem chan struct{}
}

func NewStorageInputFactory(options StorageInputOptions) (HistoricalInputFactory, error) {
	if options.Namespace == "" || options.FromMS <= 0 || options.ToMS < options.FromMS || len(options.Streams) == 0 || options.PageRows <= 0 || options.PrefetchRows < 0 {
		return nil, errors.New("runner: storage input requires namespace, range, streams and positive page budget")
	}
	if options.PITPolicy != "strict" && options.PITPolicy != "static-approximation" {
		return nil, errors.New("runner: storage input requires explicit strict or static-approximation PIT policy")
	}
	if options.PITPolicy == "strict" && (options.VersionPages == nil || options.VersionPages.Identity() == "") {
		return nil, errors.New("runner: strict PIT requires an attested immutable revision reader; latest-value storage is insufficient")
	}
	if options.PITPolicy == "static-approximation" && options.QueryPage == nil {
		return nil, errors.New("runner: static approximation requires a storage page reader")
	}
	streams := make([]StorageStream, len(options.Streams))
	seen := map[string]bool{}
	for i, stream := range options.Streams {
		sub := stream.Subscription
		if sub.Ins == nil || sub.Ins.ID <= 0 || sub.Source == "" || sub.TimeFrame == "" || stream.WarmupStartMS < 0 || stream.WarmupStartMS > options.FromMS || stream.SourceVersion == "" || stream.SchemaHash == "" || seen[sub.Key().String()] {
			return nil, errors.New("runner: storage stream requires unique identity, warmup range and source/schema version")
		}
		seen[sub.Key().String()] = true
		symbol := *sub.Ins
		sub.Ins = &symbol
		sub.Fields = append([]string(nil), sub.Fields...)
		sub.SeriesFields = append([]string(nil), sub.SeriesFields...)
		stream.Subscription = sub
		streams[i] = stream
	}
	sort.Slice(streams, func(i, j int) bool {
		return streams[i].Subscription.Key().String() < streams[j].Subscription.Key().String()
	})
	options.Streams = streams
	if options.PrefetchRows == 0 {
		options.PrefetchRows = options.PageRows * len(streams)
	}
	if options.PrefetchRows < len(streams) {
		return nil, errors.New("runner: prefetch budget cannot hold one row per stream")
	}
	options.PageRows = min(options.PageRows, options.PrefetchRows/len(streams))
	versionIdentity := ""
	if options.VersionPages != nil {
		versionIdentity = options.VersionPages.Identity()
	}
	raw, err := json.Marshal(struct {
		Namespace, Policy, VersionIdentity string
		From, To                           int64
		Page, Prefetch                     int
		Streams                            []StorageStream
	}{options.Namespace, options.PITPolicy, versionIdentity, options.FromMS, options.ToMS, options.PageRows, options.PrefetchRows, streams})
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	concurrency := options.PrefetchConcurrency
	if concurrency == 0 {
		concurrency = DefaultPrefetchConcurrency
	}
	if concurrency < 0 || concurrency > maxPrefetchConcurrency {
		return nil, errors.New("runner: prefetch concurrency must be within 1..32")
	}
	options.PrefetchConcurrency = concurrency
	return &StorageInputFactory{Options: options, identity: hex.EncodeToString(digest[:]), psem: make(chan struct{}, concurrency)}, nil
}
func (f *StorageInputFactory) Identity() string { return f.identity }
func (f *StorageInputFactory) Ranges() []Chunk {
	return []Chunk{{From: f.Options.FromMS, To: f.Options.ToMS}}
}
func (f *StorageInputFactory) Open(ctx context.Context, c Rules, chunk Chunk) (HistoricalInput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if chunk.From != f.Options.FromMS || chunk.To != f.Options.ToMS || c.Snapshot.VisibilityPolicy != f.Options.PITPolicy {
		return nil, errors.New("runner: storage range or visibility policy differs from compiled input")
	}
	if c.MaxRecords < f.Options.PrefetchRows+len(f.Options.Streams) {
		return nil, errors.New("runner: retained record budget cannot hold prefetch plus stream snapshots")
	}
	input := &StorageInput{factory: f, config: c, Latest: map[fcore.StreamKey]*LatestStream{}, prevAt: math.MinInt64}
	// Eager pruning needs the runner's query shape: Visible(grid=now-delay, now) with
	// now never behind the previous delivered batch, no reception replay cutoff.
	input.Prune = !c.SourceEventDecisions && c.Snapshot.ReplayTime == 0
	for _, stream := range f.Options.Streams {
		if c.Snapshot.SourceVersions[stream.Subscription.Source] != stream.SourceVersion || c.Snapshot.Schemas[stream.Subscription.Source] != stream.SchemaHash {
			_ = input.Close()
			return nil, fmt.Errorf("runner: storage source %s metadata differs from snapshot", stream.Subscription.Source)
		}
		cursor := &storageCursor{stream: stream, offset: stream.WarmupStartMS, lastAt: -1}
		if f.Options.PITPolicy == "strict" {
			reader, err := f.Options.VersionPages.Open(ctx, stream, stream.WarmupStartMS, chunk.To, receiptScheduledSource(c, stream.Subscription.Source))
			if err != nil {
				_ = input.Close()
				return nil, err
			}
			if reader == nil {
				_ = input.Close()
				return nil, errors.New("runner: strict reader returned nil handle")
			}
			cursor.version = reader
		}
		input.cursors = append(input.cursors, cursor)
	}
	// Batches are assembled in record order (Sid, Source, TimeFrame) so the common
	// single-timeframe batch needs no sort; fill order stays the stream order.
	input.assembly = make([]*storageCursor, len(input.cursors))
	copy(input.assembly, input.cursors)
	sort.SliceStable(input.assembly, func(i, j int) bool {
		a, b := input.assembly[i].stream.Subscription, input.assembly[j].stream.Subscription
		if a.Ins.ID != b.Ins.ID {
			return a.Ins.ID < b.Ins.ID
		}
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		return a.TimeFrame < b.TimeFrame
	})
	return input, nil
}

type storageCursor struct {
	stream         StorageStream
	version        VersionPageReader
	offset, lastAt int64
	rows           []fstore.VersionRecord
	index          int
	done           bool
	// scalarPage: every row of the current page is an adopted scalar-only record,
	// so Next can copy it with the allocation-light factor.CloneScalarRecord.
	scalarPage bool
	// ahead holds the page after the current one while it is being read in the
	// background (static-approximation path only). Its offset is fully determined
	// by the page already received, so overlapping the read with replay changes
	// latency only, never page contents or order.
	ahead chan pageRead
}

type pageRead struct {
	rows []*orm.DataSeries
	err  error
}

// DefaultPrefetchConcurrency keeps the extra database connections one replay
// process may hold at 4 (the synchronous path keeps its own single connection).
const DefaultPrefetchConcurrency = 4

const maxPrefetchConcurrency = 32

type StorageInput struct {
	pctx     context.Context
	pcancel  context.CancelFunc
	pwg      sync.WaitGroup
	factory  *StorageInputFactory
	config   Rules
	cursors  []*storageCursor
	assembly []*storageCursor // cursors in batch-record order
	Latest   map[fcore.StreamKey]*LatestStream
	unread   int // loaded page rows not yet moved to latest
	// prune enables eager removal of rows that can never be selected again;
	// prevAt is the AtMS of the previous batch (lower bound of every later query's now).
	Prune  bool
	prevAt int64
	// shareBatch: the consumer treats batch records as read-only, so the retained
	// copy is the batch record itself (see ShareBatchRecords).
	shareBatch        bool
	retained, maximum int
	closed            bool
	// batchHint is the largest batch seen so far (capacity hint for the next one).
	batchHint int
}

// latestStream holds the retained rows of one stream. pruned counts rows already
// dropped because a newer row dominates them for every later Visible call; they
// still count as retained (retained / MaxRetainedRecords are unchanged) until the
// Visible call that would have removed them.
type LatestStream struct {
	Rows    []fstore.VersionRecord
	pruned  int
	trigger int // prune scan runs once len(rows) reaches this
}

// ShareBatchRecords declares that callers never modify the Values of batch
// records returned by Next. The retained history then references the same
// Values map instead of a private copy (Visible still returns clones).
func (s *StorageInput) ShareBatchRecords() { s.shareBatch = true }

// pruneStream drops rows of one stream that no later Visible call can select:
// every later query has now >= floor and grid >= floor-delay, so a row with
// EventTime <= floor-delay, AvailableAt <= floor and IngestedAt <= floor is
// eligible for all of them, and only the newest such row can ever be selected.
func (s *StorageInput) pruneStream(st *LatestStream, floor int64) {
	thr := floor - s.config.DecisionDelayMS
	best := -1
	for i := range st.Rows {
		r := &st.Rows[i]
		if r.EventTime > thr || r.AvailableAt > floor || r.IngestedAt > floor {
			continue
		}
		if best < 0 || r.EventTime > st.Rows[best].EventTime || r.EventTime == st.Rows[best].EventTime && r.Revision > st.Rows[best].Revision {
			best = i
		}
	}
	if best >= 0 {
		kept := st.Rows[:0]
		for i := range st.Rows {
			r := &st.Rows[i]
			if i == best || r.EventTime > thr || r.AvailableAt > floor || r.IngestedAt > floor {
				kept = append(kept, *r)
			} else {
				st.pruned++
			}
		}
		clear(st.Rows[len(kept):])
		st.Rows = kept
	}
	st.trigger = 2*len(st.Rows) + 4
}

func (s *StorageInput) WarmupFrom() int64 {
	from := s.factory.Options.FromMS
	for _, stream := range s.factory.Options.Streams {
		from = min(from, stream.WarmupStartMS)
	}
	return from
}

func (s *StorageInput) visibility(r fstore.VersionRecord) int64 {
	at := max(r.EventTime, r.AvailableAt)
	if receiptScheduledSource(s.config, r.Series.Source) {
		at = max(at, r.IngestedAt)
	}
	return at
}
func (s *StorageInput) fill(ctx context.Context, cursor *storageCursor) error {
	if cursor.done || cursor.index < len(cursor.rows) {
		return nil
	}
	cursor.rows = nil
	cursor.index = 0
	cursor.scalarPage = false
	options := s.factory.Options
	var records []fstore.VersionRecord
	owned := false
	if cursor.version != nil {
		rows, err := cursor.version.NextPage(ctx, options.PageRows)
		if errors.Is(err, io.EOF) {
			cursor.done = true
			return nil
		}
		if err != nil {
			return err
		}
		records = rows
	} else {
		if cursor.offset > options.ToMS {
			cursor.done = true
			return nil
		}
		end := options.ToMS
		if end < math.MaxInt64 {
			end++
		}
		var rows []*orm.DataSeries
		var err error
		if cursor.ahead != nil {
			read := <-cursor.ahead
			cursor.ahead = nil
			rows, err = read.rows, read.err
		} else {
			rows, err = options.QueryPage(ctx, cursor.stream.Subscription, cursor.offset, end, options.PageRows)
		}
		if err != nil {
			return err
		}
		if len(rows) > options.PageRows {
			return errors.New("runner: page reader exceeded requested row budget")
		}
		var lastTime int64 = -1
		records = make([]fstore.VersionRecord, 0, len(rows))
		owned = options.OwnedPages && cursor.stream.Subscription.Source == orm.SeriesSourceKline
		for _, row := range rows {
			if row == nil || row.TimeMS < cursor.offset || row.TimeMS <= lastTime || row.TimeMS >= end {
				return errors.New("runner: static page returned nil, duplicate, unordered or out-of-range observation")
			}
			lastTime = row.TimeMS
			event := row.EndMS
			if event <= 0 {
				event = row.TimeMS
			}
			copySeries := *row
			copySeries.IsWarmUp = event <= options.FromMS
			records = append(records, fstore.VersionRecord{Series: copySeries, EventTime: event, Revision: 1, AvailableAt: event, IngestedAt: event, SourceVersion: cursor.stream.SourceVersion})
		}
		if len(rows) > 0 {
			if lastTime == math.MaxInt64 {
				cursor.done = true
			} else {
				cursor.offset = lastTime + 1
				s.startAhead(ctx, cursor, end, len(rows))
			}
		}
	}
	if len(records) > options.PageRows {
		return errors.New("runner: page reader exceeded requested row budget")
	}
	if len(records) == 0 {
		cursor.done = true
		return nil
	}
	if owned {
		// records was built above from this call's own rows: convert in place.
		allScalar := true
		for i := range records {
			record := records[i]
			if err := s.checkPageRecord(cursor, record); err != nil {
				return err
			}
			adopted, scalar, err := fstore.AdoptVersionRecord(record)
			if err != nil {
				return err
			}
			allScalar = allScalar && scalar
			records[i] = adopted
		}
		cursor.rows, cursor.scalarPage = records, allScalar
		s.unread += len(records)
		return s.checkBound()
	}
	cursor.rows = make([]fstore.VersionRecord, 0, len(records))
	for _, record := range records {
		if err := s.checkPageRecord(cursor, record); err != nil {
			return err
		}
		clone, err := fstore.CloneVersionRecord(record)
		if err != nil {
			return err
		}
		cursor.rows = append(cursor.rows, clone)
		s.unread++
	}
	return s.checkBound()
}

func (s *StorageInput) checkPageRecord(cursor *storageCursor, record fstore.VersionRecord) error {
	if record.Series.Sid != cursor.stream.Subscription.Ins.ID || record.Series.Source != cursor.stream.Subscription.Source || record.Series.TimeFrame != cursor.stream.Subscription.TimeFrame || record.SourceVersion != cursor.stream.SourceVersion {
		return errors.New("runner: storage page returned foreign stream/version")
	}
	at := s.visibility(record)
	if at < cursor.lastAt {
		return errors.New("runner: storage pages are not visibility ordered")
	}
	cursor.lastAt = at
	return nil
}

// Memory bound: pages already read ahead wait unconsumed in their channel (at most
// one per stream, <= PrefetchRows = PageRows x streams <= MaxRecords/2 rows) and are
// not counted by checkBound, so resident rows stay <= 1.5 x MaxRecords.
// startAhead reads the next page of a static cursor in the background. A page
// shorter than the budget may still be followed by data (byte-limited reads),
// so the successor is requested exactly as the synchronous path would.
func (s *StorageInput) startAhead(ctx context.Context, cursor *storageCursor, end int64, got int) {
	// Only database-backed K-line pages are read ahead: that reader takes its own
	// pooled connection per call. Other sources keep the single-goroutine contract.
	if cursor.stream.Subscription.Source != orm.SeriesSourceKline || cursor.offset > s.factory.Options.ToMS || got == 0 {
		return
	}
	// pctx derives from the ctx of the first Next call; callers must pass the same
	// run-scoped context to every Next (a short per-call ctx would cancel read-ahead).
	if s.pctx == nil {
		s.pctx, s.pcancel = context.WithCancel(ctx)
	}
	ch := make(chan pageRead, 1)
	cursor.ahead = ch
	sub, offset, limit, query, pctx, sem := cursor.stream.Subscription, cursor.offset, s.factory.Options.PageRows, s.factory.Options.QueryPage, s.pctx, s.factory.psem
	s.pwg.Add(1)
	goroutine.Go(pctx, "finput.StorageInput.startAhead", func() {
		defer s.pwg.Done()
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-pctx.Done():
			ch <- pageRead{err: pctx.Err()}
			return
		}
		rows, err := query(pctx, sub, offset, end, limit)
		ch <- pageRead{rows: rows, err: err}
	})
}
func (s *StorageInput) checkBound() error {
	count := s.retained + s.unread
	s.maximum = max(s.maximum, count)
	if count > s.config.MaxRecords {
		return errors.New("runner: storage replay retained record budget exceeded")
	}
	return nil
}
func (s *StorageInput) Next(ctx context.Context) (HistoricalBatch, error) {
	if s.closed {
		return HistoricalBatch{}, errors.New("runner: storage input closed")
	}
	if err := ctx.Err(); err != nil {
		return HistoricalBatch{}, err
	}
	next := int64(math.MaxInt64)
	for _, cursor := range s.cursors {
		if err := s.fill(ctx, cursor); err != nil {
			return HistoricalBatch{}, err
		}
		if cursor.index < len(cursor.rows) {
			next = min(next, s.visibility(cursor.rows[cursor.index]))
		}
	}
	if next == math.MaxInt64 || next > s.factory.Options.ToMS {
		return HistoricalBatch{}, io.EOF
	}
	batch := HistoricalBatch{AtMS: next}
	if s.batchHint > 0 {
		// consecutive batches carry similar record counts: skip the doubling regrowth
		batch.Records = make([]fstore.VersionRecord, 0, s.batchHint)
	}
	for _, cursor := range s.assembly {
		for {
			if cursor.index == len(cursor.rows) {
				if err := s.fill(ctx, cursor); err != nil {
					return HistoricalBatch{}, err
				}
			}
			if cursor.index == len(cursor.rows) || s.visibility(cursor.rows[cursor.index]) != next {
				break
			}
			record := cursor.rows[cursor.index]
			cursor.rows[cursor.index] = fstore.VersionRecord{}
			cursor.index++
			s.unread--
			var clone fstore.VersionRecord
			if s.shareBatch {
				clone = record
			} else if cursor.scalarPage {
				clone = fstore.CloneScalarRecord(record)
			} else {
				var err error
				if clone, err = fstore.CloneVersionRecord(record); err != nil {
					return HistoricalBatch{}, err
				}
			}
			key := fcore.StreamKey{SID: record.Series.Sid, Source: record.Series.Source, TimeFrame: record.Series.TimeFrame}
			st := s.Latest[key]
			if st == nil {
				st = &LatestStream{trigger: 4}
				s.Latest[key] = st
			}
			st.Rows = append(st.Rows, clone)
			if s.Prune && s.prevAt != math.MinInt64 && len(st.Rows) >= st.trigger {
				s.pruneStream(st, s.prevAt)
			}
			s.retained++
			batch.Records = append(batch.Records, record)
			if err := s.checkBound(); err != nil {
				return HistoricalBatch{}, err
			}
		}
	}
	SortHistoricalRecords(batch.Records)
	s.prevAt = next
	s.batchHint = max(s.batchHint, len(batch.Records))
	return batch, nil
}
func (s *StorageInput) Visible(ctx context.Context, grid, now, replay int64) ([]fstore.VersionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed {
		return nil, errors.New("runner: storage input closed")
	}
	var result []fstore.VersionRecord
	for _, st := range s.Latest {
		rows := st.Rows
		latest := -1
		for i, row := range rows {
			if row.EventTime > grid || row.AvailableAt > now || row.IngestedAt > now || replay != 0 && row.IngestedAt > replay {
				continue
			}
			if latest < 0 || row.EventTime > rows[latest].EventTime || row.EventTime == rows[latest].EventTime && row.Revision > rows[latest].Revision {
				latest = i
			}
		}
		if latest < 0 {
			continue
		}
		selected := rows[latest]
		clone, err := fstore.CloneVersionRecord(selected)
		if err != nil {
			return nil, err
		}
		result = append(result, clone)
		// Future event rows survive a delayed decision. Older observations cannot
		// affect a later grid; late revisions of them remain behind selected event.
		kept := rows[:0]
		for i, row := range rows {
			if i == latest || row.EventTime > grid || row.AvailableAt > now || row.IngestedAt > now || replay != 0 && row.IngestedAt > replay {
				kept = append(kept, row)
			} else {
				s.retained--
			}
		}
		clear(rows[len(kept):])
		s.retained -= st.pruned
		st.Rows, st.pruned = kept, 0
		st.trigger = 2*len(kept) + 4
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.EventTime != b.EventTime {
			return a.EventTime < b.EventTime
		}
		if a.Series.Sid != b.Series.Sid {
			return a.Series.Sid < b.Series.Sid
		}
		if a.Series.Source != b.Series.Source {
			return a.Series.Source < b.Series.Source
		}
		return a.Series.TimeFrame < b.Series.TimeFrame
	})
	return result, nil
}
func (s *StorageInput) MaxRetainedRecords() int { return s.maximum }
func (s *StorageInput) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	if s.pcancel != nil {
		s.pcancel()
	}
	s.pwg.Wait()
	var err error
	for _, cursor := range s.cursors {
		if cursor.version != nil {
			err = errors.Join(err, cursor.version.Close())
		}
		cursor.rows = nil
	}
	s.Latest = nil
	return err
}
