package factor

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/orm/fin"
)

// FinPanelSpec names one fundamentals field as a panel: at every grid time the figure of the latest report
// published at or before it (the Fin leaf, materialised).
type FinPanelSpec struct {
	Statement string
	Period    string // read view; "" = the statement's default
	Field     string // "<name>[@prev|yoy|growth|yoy_growth]", or period_end / pub_ms / age_ms
	MaxAgeMS  int64  // staleness limit: a report published more than this before the grid time yields NaN; 0 = none
}

func (s FinPanelSpec) normalize() (FinPanelSpec, fin.FinFieldRef, error) {
	if !fin.IsFinStatement(s.Statement) {
		return s, fin.FinFieldRef{}, fmt.Errorf("factor: unknown fundamentals statement %q", s.Statement)
	}
	source := fin.FinSource(s.Statement, s.Period)
	statement, period, ok := fin.ParseFinSource(source)
	if !ok {
		return s, fin.FinFieldRef{}, fmt.Errorf("factor: statement %q has no view %q", s.Statement, s.Period)
	}
	s.Statement, s.Period = statement, period
	ref, err := fin.ParseFinFieldRef(s.Field)
	if err != nil {
		return s, ref, fmt.Errorf("factor: %w", err)
	}
	if finMetaOf(ref.Name) != finMetaNone && ref.View != fin.FinViewCur {
		return s, ref, fmt.Errorf("factor: %s has no derived view", ref.Name)
	}
	if s.MaxAgeMS < 0 {
		return s, ref, errors.New("factor: fundamentals panel max age must be nonnegative")
	}
	s.Field = finRefText(ref.Name, ref.View)
	return s, ref, nil
}

// Source is the fundamentals view the panel reads (orm.FinSource).
func (s FinPanelSpec) Source() string { return fin.FinSource(s.Statement, s.Period) }

// FinChangeFeed tells a panel cache what was published in a time window. Rows are append-only, so an unchanged
// fingerprint of a publication window means the window is unchanged. The production implementation wraps
// (*orm.Queries).GetFinFingerprint and FinPublishedBetween; windows are [fromMS, toMS).
type FinChangeFeed interface {
	FinFingerprint(ctx context.Context, statement string, fromMS, toMS int64) (fin.FinFingerprint, error)
	FinPublishedBetween(ctx context.Context, statement string, fromMS, toMS int64) ([]int32, error)
}

// finWindow is a publication window and the fingerprint a cached chunk was built against.
type finWindow struct {
	From, To int64
	FP       fin.FinFingerprint
}

// panelEntry is one cached chunk. The chunk and windows are replaced as a whole when it is refreshed, so panels
// handed out earlier keep the data they were built with.
type panelEntry struct {
	key     string
	chunk   *PanelChunk
	windows []finWindow
}

// PanelBuildStats reports what one FinPanel call did.
type PanelBuildStats struct {
	Chunks         int // chunks of the grid
	Hits           int // served from the cache unchanged
	DiskHits       int // of Hits, read from the on-disk store
	Rebuilt        int // built from scratch
	Refreshed      int // only the columns of instruments with new publications were recomputed
	ColumnsRebuilt int // instrument columns recomputed in refreshed chunks
	LoaderCalls    int
}

// PanelStore builds fundamentals panels by cursor sweep and caches their year chunks.
//
// A chunk is keyed by (field identity, instrument list, calendar and grid times of the chunk). It depends on
// exactly the rows published at or before its last grid time, and is valid while the fingerprints of three
// publication windows are unchanged: everything before the previous calendar year, the previous year, and the
// chunk's own year up to its last grid time. When only the two recent windows changed, the instruments that
// published inside them are the only columns that can differ, and only those are recomputed; a change in the
// oldest window (a backfill) rebuilds the chunk. A row published at P therefore never invalidates a chunk that
// ends before P.
//
// Without a change feed nothing can be validated, so nothing is cached.
type PanelStore struct {
	loader FinLoader
	feed   FinChangeFeed
	dir    string

	mu      sync.Mutex
	maximum int
	used    int
	entries map[string]*list.Element
	lru     *list.List
}

// NewPanelStore creates a store. maxBytes bounds the in-memory chunks (least recently used chunks are dropped
// first). dir, when not empty, additionally keeps every chunk as a file (gob, published by atomic rename) so a
// later process starts warm; files are validated against the change feed exactly like memory entries.
func NewPanelStore(loader FinLoader, feed FinChangeFeed, maxBytes int, dir string) (*PanelStore, error) {
	if loader == nil {
		return nil, errors.New("factor: panel store requires a fundamentals loader")
	}
	if maxBytes < 0 {
		return nil, errors.New("factor: panel store byte budget must be nonnegative")
	}
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	return &PanelStore{loader: loader, feed: feed, dir: dir, maximum: maxBytes, entries: map[string]*list.Element{}, lru: list.New()}, nil
}

// Bytes is the memory currently held by cached chunks.
func (ps *PanelStore) Bytes() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.used
}

func (ps *PanelStore) get(key string) *panelEntry {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if el := ps.entries[key]; el != nil {
		ps.lru.MoveToFront(el)
		return el.Value.(*panelEntry)
	}
	return nil
}

func (ps *PanelStore) put(entry *panelEntry) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if el := ps.entries[entry.key]; el != nil {
		ps.used -= el.Value.(*panelEntry).chunk.bytes()
		ps.lru.Remove(el)
		delete(ps.entries, entry.key)
	}
	size := entry.chunk.bytes()
	if size > ps.maximum {
		return
	}
	for ps.used+size > ps.maximum {
		back := ps.lru.Back()
		old := back.Value.(*panelEntry)
		ps.used -= old.chunk.bytes()
		delete(ps.entries, old.key)
		ps.lru.Remove(back)
	}
	ps.entries[entry.key] = ps.lru.PushFront(entry)
	ps.used += size
}

func sidsIdentity(sids []int32) string {
	digest := sha256.New()
	var buf [4]byte
	for _, sid := range sids {
		binary.LittleEndian.PutUint32(buf[:], uint32(sid))
		digest.Write(buf[:])
	}
	return hex.EncodeToString(digest.Sum(nil)[:12])
}

func yearStartMS(year int) int64 {
	return time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
}

// chunkWindows are the publication windows chunk sp depends on (see PanelStore).
func chunkWindows(grid *PanelGrid, sp panelSpan) []finWindow {
	last := grid.Times[sp.hi-1] + 1
	// The year of the first grid time, not of the date label, bounds the windows: both are UTC instants.
	year := time.UnixMilli(grid.Times[sp.lo]).UTC().Year()
	older, recent := yearStartMS(year-1), yearStartMS(year)
	return []finWindow{{From: 0, To: older}, {From: older, To: recent}, {From: recent, To: last}}
}

type finPanelRun struct {
	ps    *PanelStore
	ctx   context.Context
	spec  FinPanelSpec
	ref   fin.FinFieldRef
	grid  *PanelGrid
	sids  []int32
	stats *PanelBuildStats
	fps   map[[2]int64]fin.FinFingerprint
	all   map[int32]*fin.FinTimeline // every instrument, loaded at most once per call
}

func (r *finPanelRun) fingerprint(from, to int64) (fin.FinFingerprint, error) {
	key := [2]int64{from, to}
	if fp, ok := r.fps[key]; ok {
		return fp, nil
	}
	fp, err := r.ps.feed.FinFingerprint(r.ctx, r.spec.Statement, from, to)
	if err != nil {
		return fp, err
	}
	r.fps[key] = fp
	return fp, nil
}

func (r *finPanelRun) load(sids []int32) (map[int32]*fin.FinTimeline, error) {
	var fields []string
	if finMetaOf(r.ref.Name) == finMetaNone {
		fields = []string{r.ref.Name}
	} else {
		fields = []string{}
	}
	r.stats.LoaderCalls++
	return r.ps.loader.LoadFin(r.ctx, fin.FinLoadOptions{Statement: r.spec.Statement, Period: r.spec.Period, Sids: sids, Fields: fields,
		FromMS: r.grid.Times[0], ToMS: r.grid.Times[len(r.grid.Times)-1], LookbackMS: r.spec.MaxAgeMS})
}

func (r *finPanelRun) loadAll() (map[int32]*fin.FinTimeline, error) {
	if r.all != nil {
		return r.all, nil
	}
	all, err := r.load(r.sids)
	if err != nil {
		return nil, err
	}
	if all == nil {
		all = map[int32]*fin.FinTimeline{}
	}
	r.all = all
	return all, nil
}

// fillColumn sweeps one instrument's cursor over the rows of a chunk.
func (r *finPanelRun) fillColumn(data []float64, sp panelSpan, s int, tl *fin.FinTimeline) {
	n := len(r.sids)
	meta := &finNodeMeta{view: r.ref.View, meta: finMetaOf(r.ref.Name), maxAge: r.spec.MaxAgeMS, col: 0}
	st := finAssetState{cur: []fin.FinCursor{tl.At(r.grid.Times[sp.lo])}, cols: [][]int{{tl.FieldIndex(r.ref.Name)}}}
	for t := sp.lo; t < sp.hi; t++ {
		gridMS := r.grid.Times[t]
		st.cur[0].Advance(gridMS)
		value := finValue(meta, &st, gridMS)
		cell := (t-sp.lo)*n + s
		if value.Validity == Valid {
			data[cell] = value.Value
		} else {
			data[cell] = nan
		}
	}
}

func (r *finPanelRun) build(sp panelSpan) (*PanelChunk, error) {
	timelines, err := r.loadAll()
	if err != nil {
		return nil, err
	}
	n := len(r.sids)
	data := make([]float64, (sp.hi-sp.lo)*n)
	for s, sid := range r.sids {
		r.fillColumn(data, sp, s, timelines[sid])
	}
	return &PanelChunk{Lo: sp.lo, Hi: sp.hi, Data: data}, nil
}

// FinPanel returns the panel of a fundamentals field over the grid for the instruments (ascending sids).
// Unchanged chunks come from the cache; the rest are built by sweeping every instrument's timeline cursor over
// the chunk's grid times. The result equals a build from scratch.
func (ps *PanelStore) FinPanel(ctx context.Context, spec FinPanelSpec, grid *PanelGrid, sids []int32) (*Panel, PanelBuildStats, error) {
	var stats PanelBuildStats
	spec, ref, err := spec.normalize()
	if err != nil {
		return nil, stats, err
	}
	if grid == nil || grid.Len() == 0 {
		return nil, stats, errors.New("factor: panel grid required")
	}
	if !slices.IsSorted(sids) || len(slices.Compact(slices.Clone(sids))) != len(sids) {
		return nil, stats, errors.New("factor: panel instruments must be ascending and distinct")
	}
	run := &finPanelRun{ps: ps, ctx: ctx, spec: spec, ref: ref, grid: grid, sids: sids, stats: &stats, fps: map[[2]int64]fin.FinFingerprint{}}
	spans := grid.spans()
	stats.Chunks = len(spans)
	chunks := make([]*PanelChunk, len(spans))
	base := fmt.Sprintf("%s|%s|%d|%s", spec.Source(), spec.Field, spec.MaxAgeMS, sidsIdentity(sids))
	for i, sp := range spans {
		if ps.feed == nil {
			if chunks[i], err = run.build(sp); err != nil {
				return nil, stats, err
			}
			stats.Rebuilt++
			continue
		}
		sum := sha256.Sum256([]byte(base + "|" + grid.spanIdentity(sp)))
		key := hex.EncodeToString(sum[:16])
		windows := chunkWindows(grid, sp)
		for w := range windows {
			if windows[w].FP, err = run.fingerprint(windows[w].From, windows[w].To); err != nil {
				return nil, stats, err
			}
		}
		entry, fromDisk := ps.get(key), false
		if entry == nil && ps.dir != "" {
			if entry = ps.readDisk(key, sp, len(sids)); entry != nil {
				fromDisk = true
			}
		}
		chunk, refreshed, err := run.reuse(entry, sp, windows)
		if err != nil {
			return nil, stats, err
		}
		switch {
		case chunk == nil:
			if chunk, err = run.build(sp); err != nil {
				return nil, stats, err
			}
			stats.Rebuilt++
		case refreshed:
			stats.Refreshed++
		default:
			stats.Hits++
			if fromDisk {
				stats.DiskHits++
			}
		}
		chunks[i] = &PanelChunk{Lo: sp.lo, Hi: sp.hi, Data: chunk.Data}
		if entry == nil || entry.chunk != chunk || fromDisk {
			fresh := &panelEntry{key: key, chunk: chunk, windows: windows}
			ps.put(fresh)
			if ps.dir != "" && !(fromDisk && entry.chunk == chunk) {
				if err = ps.writeDisk(fresh, len(sids)); err != nil {
					return nil, stats, err
				}
			}
		}
	}
	return newPanel(spec.Source()+"."+spec.Field, grid, sids, chunks), stats, nil
}

// reuse validates a cached chunk against the current fingerprints. It returns the chunk to use (nil = build
// from scratch) and whether columns were recomputed.
func (r *finPanelRun) reuse(entry *panelEntry, sp panelSpan, windows []finWindow) (*PanelChunk, bool, error) {
	if entry == nil || len(entry.windows) != len(windows) || len(entry.chunk.Data) != (sp.hi-sp.lo)*len(r.sids) {
		return nil, false, nil
	}
	var changed []finWindow
	for w, window := range windows {
		cached := entry.windows[w]
		if cached.From != window.From || cached.To != window.To {
			return nil, false, nil
		}
		if cached.FP != window.FP {
			if w == 0 {
				return nil, false, nil // old history was backfilled: every column may differ
			}
			changed = append(changed, window)
		}
	}
	if len(changed) == 0 {
		return entry.chunk, false, nil
	}
	affected := make(map[int32]bool)
	for _, window := range changed {
		published, err := r.ps.feed.FinPublishedBetween(r.ctx, r.spec.Statement, window.From, window.To)
		if err != nil {
			return nil, false, err
		}
		for _, sid := range published {
			if _, ok := slices.BinarySearch(r.sids, sid); ok {
				affected[sid] = true
			}
		}
	}
	data := slices.Clone(entry.chunk.Data)
	if len(affected) > 0 {
		timelines := r.all
		if timelines == nil {
			list := make([]int32, 0, len(affected))
			for sid := range affected {
				list = append(list, sid)
			}
			slices.Sort(list)
			var err error
			if timelines, err = r.load(list); err != nil {
				return nil, false, err
			}
		}
		for sid := range affected {
			s, _ := slices.BinarySearch(r.sids, sid)
			r.fillColumn(data, sp, s, timelines[sid])
			r.stats.ColumnsRebuilt++
		}
	}
	return &PanelChunk{Lo: sp.lo, Hi: sp.hi, Data: data}, true, nil
}

// ---- on-disk chunks ----

type panelFileHeader struct {
	Version int
	Key     string
	Cols    int
	Rows    int
	Hash    string
	Windows []finWindow
}

func panelDataHash(data []float64) string {
	digest := sha256.New()
	var buf [8]byte
	for _, v := range data {
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(v))
		digest.Write(buf[:])
	}
	return hex.EncodeToString(digest.Sum(nil))
}

func (ps *PanelStore) chunkPath(key string) string {
	return filepath.Join(ps.dir, "panel-"+key+".gob")
}

func (ps *PanelStore) writeDisk(entry *panelEntry, cols int) error {
	var buffer bytes.Buffer
	encoder := gob.NewEncoder(&buffer)
	header := panelFileHeader{Version: 1, Key: entry.key, Cols: cols, Rows: entry.chunk.Hi - entry.chunk.Lo, Hash: panelDataHash(entry.chunk.Data), Windows: entry.windows}
	if err := encoder.Encode(header); err != nil {
		return err
	}
	if err := encoder.Encode(entry.chunk.Data); err != nil {
		return err
	}
	file, err := os.CreateTemp(ps.dir, ".panel-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(buffer.Bytes()); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	// A refreshed chunk replaces its file; rename publishes it atomically.
	return os.Rename(file.Name(), ps.chunkPath(entry.key))
}

// readDisk loads a stored chunk; any unreadable, mismatching or corrupt file is treated as absent.
func (ps *PanelStore) readDisk(key string, sp panelSpan, cols int) *panelEntry {
	file, err := os.Open(ps.chunkPath(key))
	if err != nil {
		return nil
	}
	defer file.Close()
	decoder := gob.NewDecoder(file)
	var header panelFileHeader
	if err = decoder.Decode(&header); err != nil || header.Version != 1 || header.Key != key || header.Cols != cols || header.Rows != sp.hi-sp.lo {
		return nil
	}
	var data []float64
	if err = decoder.Decode(&data); err != nil || len(data) != header.Rows*header.Cols || panelDataHash(data) != header.Hash {
		return nil
	}
	return &panelEntry{key: key, chunk: &PanelChunk{Lo: sp.lo, Hi: sp.hi, Data: data}, windows: header.Windows}
}

// BuildFinPanel builds a fundamentals panel from timelines the caller already holds, without a cache.
func BuildFinPanel(spec FinPanelSpec, grid *PanelGrid, sids []int32, timelines map[int32]*fin.FinTimeline) (*Panel, error) {
	loader := FinLoaderFunc(func(context.Context, fin.FinLoadOptions) (map[int32]*fin.FinTimeline, error) { return timelines, nil })
	ps := &PanelStore{loader: loader}
	panel, _, err := ps.FinPanel(context.Background(), spec, grid, sids)
	return panel, err
}
