package fstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"slices"
	"strconv"
	"sync"

	"github.com/banbox/banbot/orm"
)

// RecordHasher computes ContentHash(record) for VersionRecords whose Values hold
// only basic scalars (every K-line / extension row) without reflection, map
// iteration or per-call allocation. The digest is byte-identical to
// ContentHash(record): the canonical encoding is produced by the same layout
// (type headers, field names, key order) and then hashed with sha256, so
// consumers that fold per-record digests (the replay InputDigest) see the same
// value as before. Records outside the fast contract (non-scalar Values, symbol
// or adjustment pointers, private aggregation state) take the reflective path.
//
// A RecordHasher is not safe for concurrent use.
type RecordHasher struct {
	buf []byte
	// keys remembers the sorted canonical key encodings of the last Values map.
	// Another map with the same length whose every cached key is present has
	// exactly the same key set, so the sorted order is reused without iterating.
	keys []hashedKey
}

type hashedKey struct {
	name    string
	encoded []byte // "<len>:" + typeStringHeader + "<n>:<name>;"
}

// recordLayout caches the constant byte runs between the variable parts of the
// canonical encoding of VersionRecord (derived by reflection once, so a future
// struct change makes the fast path switch itself off instead of diverging).
var recordLayout = func() *recordLayoutBytes { l := buildRecordLayout(); return &l }()

type recordLayoutBytes struct {
	ok bool
	// each piece ends right before the next variable value
	head       []byte // VersionRecord header + "Series" + DataSeries header + "Source" + string header
	sid        []byte // "Sid" + int32 header
	timeMS     []byte
	endMS      []byte
	timeFrame  []byte
	closed     []byte
	isWarmUp   []byte
	values     []byte // "Values" + map header
	tail       []byte // "Ins" ptr nil, "Adj" ptr nil, "aggRows" nil, then EventTime...
	eventTime  []byte
	revision   []byte
	availableA []byte
	ingestedAt []byte
	sourceVer  []byte
	nilValues  []byte
}

func buildRecordLayout() recordLayoutBytes {
	vt := reflect.TypeOf(VersionRecord{})
	st := reflect.TypeOf(orm.DataSeries{})
	wantV := []struct {
		name string
		kind reflect.Kind
	}{{"Series", reflect.Struct}, {"EventTime", reflect.Int64}, {"Revision", reflect.Uint64}, {"AvailableAt", reflect.Int64}, {"IngestedAt", reflect.Int64}, {"SourceVersion", reflect.String}}
	if vt.NumField() != len(wantV) {
		return recordLayoutBytes{}
	}
	for i, w := range wantV {
		if f := vt.Field(i); f.Name != w.name || f.Type.Kind() != w.kind {
			return recordLayoutBytes{}
		}
	}
	wantS := []struct {
		name string
		typ  reflect.Type
	}{
		{"Source", reflect.TypeOf("")}, {"Sid", reflect.TypeOf(int32(0))}, {"TimeMS", reflect.TypeOf(int64(0))},
		{"EndMS", reflect.TypeOf(int64(0))}, {"TimeFrame", reflect.TypeOf("")}, {"Closed", reflect.TypeOf(false)},
		{"IsWarmUp", reflect.TypeOf(false)}, {"Values", reflect.TypeOf(map[string]any(nil))},
		{"Ins", reflect.TypeOf((*orm.Instrument)(nil))}, {"Adj", reflect.TypeOf((*orm.AdjInfo)(nil))},
		{"aggRows", reflect.TypeOf([]*orm.DataSeries(nil))},
	}
	if st.NumField() != len(wantS) {
		return recordLayoutBytes{}
	}
	for i, w := range wantS {
		if f := st.Field(i); f.Name != w.name || f.Type != w.typ {
			return recordLayoutBytes{}
		}
	}
	h := typeHeader
	l := recordLayoutBytes{ok: true}
	l.head = []byte(h(vt) + "Series" + h(st) + "Source" + h(wantS[0].typ))
	l.sid = []byte("Sid" + h(wantS[1].typ))
	l.timeMS = []byte("TimeMS" + h(wantS[2].typ))
	l.endMS = []byte("EndMS" + h(wantS[3].typ))
	l.timeFrame = []byte("TimeFrame" + h(wantS[4].typ))
	l.closed = []byte("Closed" + h(wantS[5].typ))
	l.isWarmUp = []byte("IsWarmUp" + h(wantS[6].typ))
	l.values = []byte("Values" + h(wantS[7].typ))
	l.nilValues = []byte("nil;")
	l.tail = []byte("Ins" + h(wantS[8].typ) + "nil;" + "Adj" + h(wantS[9].typ) + "nil;" + "aggRows" + h(wantS[10].typ) + "nil;" + "EventTime" + h(reflect.TypeOf(int64(0))))
	l.revision = []byte("Revision" + h(reflect.TypeOf(uint64(0))))
	l.availableA = []byte("AvailableAt" + h(reflect.TypeOf(int64(0))))
	l.ingestedAt = []byte("IngestedAt" + h(reflect.TypeOf(int64(0))))
	l.sourceVer = []byte("SourceVersion" + h(reflect.TypeOf("")))
	return l
}

// appendRecord appends the canonical encoding of r to b, or reports false (b unchanged in length) when r is
// outside the fast contract.
func (h *RecordHasher) appendRecord(b []byte, r *VersionRecord) ([]byte, bool) {
	l := recordLayout
	if !l.ok || r.Series.Ins != nil || r.Series.Adj != nil || !r.Series.HasNoAggRows() {
		return b, false
	}
	base := b
	b = append(b, l.head...)
	b = appendLenString(b, r.Series.Source)
	b = append(b, l.sid...)
	b = strconv.AppendInt(b, int64(r.Series.Sid), 10)
	b = append(b, ';')
	b = append(b, l.timeMS...)
	b = strconv.AppendInt(b, r.Series.TimeMS, 10)
	b = append(b, ';')
	b = append(b, l.endMS...)
	b = strconv.AppendInt(b, r.Series.EndMS, 10)
	b = append(b, ';')
	b = append(b, l.timeFrame...)
	b = appendLenString(b, r.Series.TimeFrame)
	b = append(b, l.closed...)
	b = appendBool(b, r.Series.Closed)
	b = append(b, l.isWarmUp...)
	b = appendBool(b, r.Series.IsWarmUp)
	b = append(b, l.values...)
	values := r.Series.Values
	if values == nil {
		b = append(b, l.nilValues...)
	} else {
		var active map[visit]bool
		var err error
		if b, err = h.appendValues(b, values, &active); err != nil {
			return base, false
		}
	}
	b = append(b, l.tail...)
	b = strconv.AppendInt(b, r.EventTime, 10)
	b = append(b, ';')
	b = append(b, l.revision...)
	b = strconv.AppendUint(b, r.Revision, 10)
	b = append(b, ';')
	b = append(b, l.availableA...)
	b = strconv.AppendInt(b, r.AvailableAt, 10)
	b = append(b, ';')
	b = append(b, l.ingestedAt...)
	b = strconv.AppendInt(b, r.IngestedAt, 10)
	b = append(b, ';')
	b = append(b, l.sourceVer...)
	return appendLenString(b, r.SourceVersion), true
}

// appendValues appends the canonical encoding of a map[string]any (after its type header): entries in sorted
// encoded-key order, scalars without reflection. A nested or exotic value only encodes that one value
// reflectively, so the envelope and the remaining scalars stay on the fast path.
func (h *RecordHasher) appendValues(b []byte, values map[string]any, active *map[visit]bool) ([]byte, error) {
	if !h.sameKeys(values) {
		h.rebuildKeys(values)
	}
	for _, k := range h.keys {
		// the key length prefix of the map entry, then the encoded key, then the value
		b = appendInt(b, int64(len(k.encoded)), ':')
		b = append(b, k.encoded...)
		var ok bool
		if b, ok = appendScalarAny(b, values[k.name]); ok {
			continue
		}
		holder := values[k.name]
		var err error
		if b, err = appendCanonical(b, reflect.ValueOf(&holder).Elem(), active); err != nil {
			return b, err
		}
	}
	return b, nil
}

func (h *RecordHasher) sameKeys(values map[string]any) bool {
	if len(values) != len(h.keys) {
		return false
	}
	for _, k := range h.keys {
		if _, ok := values[k.name]; !ok {
			return false
		}
	}
	return true
}

// rebuildKeys re-derives the sorted key encodings, reusing the previous key buffers.
func (h *RecordHasher) rebuildKeys(values map[string]any) {
	keys := slices.Grow(h.keys[:0], len(values))[:0]
	i := 0
	for name := range values {
		var enc []byte
		if i < cap(keys) {
			enc = keys[:cap(keys)][i].encoded[:0]
		}
		enc = append(enc, typeStringHeader...)
		enc = appendLenString(enc, name)
		keys = append(keys, hashedKey{name: name, encoded: enc})
		i++
	}
	slices.SortFunc(keys, func(a, b hashedKey) int { return bytes.Compare(a.encoded, b.encoded) })
	h.keys = keys
}

// Digest returns hex(sha256(canonical(record))), identical to ContentHash(record).
func (h *RecordHasher) Digest(r *VersionRecord) ([sha256.Size * 2]byte, error) {
	var out [sha256.Size * 2]byte
	if b, ok := h.appendRecord(h.buf[:0], r); ok {
		h.buf = b
		sum := sha256.Sum256(b)
		hex.Encode(out[:], sum[:])
		return out, nil
	}
	s, err := ContentHash(*r)
	if err != nil {
		return out, err
	}
	copy(out[:], s)
	return out, nil
}

var recordHasherPool = sync.Pool{New: func() any { return &RecordHasher{} }}
