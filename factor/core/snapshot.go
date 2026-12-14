package fcore

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"

	fstore "github.com/banbox/banbot/factor/store"
)

type Universe struct {
	Version    string
	Investable []int32
	Reference  []int32
	Tradable   []int32
	Evaluation []int32
	Tracked    []int32
	Static     bool
}

func cloneUniverse(u Universe) Universe {
	u.Investable = SortedSIDs(u.Investable)
	u.Reference = SortedSIDs(u.Reference)
	u.Tradable = SortedSIDs(u.Tradable)
	u.Evaluation = SortedSIDs(u.Evaluation)
	u.Tracked = SortedSIDs(u.Tracked)
	return u
}

func SortedSIDs(sids []int32) []int32 {
	copy := slices.Clone(sids)
	slices.Sort(copy)
	return slices.Compact(copy)
}

type SnapshotSpec struct {
	// TrackedQuotesOnly separates account position monitoring from factor data
	// readiness. The default retains standalone Session tracked continuity.
	TrackedQuotesOnly bool
	// GridTime identifies the logical decision observation. Zero defaults to
	// DecisionTime. DecisionTime separately fixes the actual visibility cutoff.
	GridTime     int64
	DecisionTime int64
	ReplayTime   int64
	Universe     Universe
	SIDMap       map[int32]string
	// Assets is the asset class of each sid (orm.Instrument.Asset), when the producer knows it. It is derived from
	// the sid's identity, so it is not part of the snapshot content hash. The built-in crypto sector table
	// (SectorCode) classifies only crypto instruments: a sid whose class is known and not crypto has no sector.
	Assets            map[int32]string `hash:"-"`
	Schemas           map[string]string
	SourceVersions    map[string]string
	AdjustmentVersion string
	VisibilityPolicy  string
}

func ActiveFactorSIDs(spec SnapshotSpec) []int32 {
	ids := append(slices.Clone(spec.Universe.Reference), spec.Universe.Investable...)
	if !spec.TrackedQuotesOnly {
		ids = append(ids, spec.Universe.Tracked...)
	}
	return SortedSIDs(ids)
}

func cloneSpec(s SnapshotSpec) SnapshotSpec {
	s.Universe = cloneUniverse(s.Universe)
	s.SIDMap = maps.Clone(s.SIDMap)
	s.Assets = maps.Clone(s.Assets)
	s.Schemas = maps.Clone(s.Schemas)
	s.SourceVersions = maps.Clone(s.SourceVersions)
	return s
}
func CloneSnapshotSpec(s SnapshotSpec) SnapshotSpec { return cloneSpec(s) }
func CloneUniverse(u Universe) Universe             { return cloneUniverse(u) }

type Requirement struct {
	SID        int32
	Source     string
	TimeFrame  string
	EventTime  int64
	AsOfLatest bool
	MaxAge     int64
}
type StreamKey struct {
	SID       int32
	Source    string
	TimeFrame string
}
type SnapshotStatus struct {
	Expected []StreamKey
	Arrived  []StreamKey
	Invalid  []StreamKey
	// InvalidRows says why each Invalid stream was rejected: the event time of the row that arrived against the
	// time the requirement asked for (same order as Invalid).
	InvalidRows []InvalidRow
	Sources     []string
	Ready       bool
}

// InvalidRow is a stream whose newest visible row does not satisfy its requirement: Found is the row's event time
// (the end of its bar), Want the grid time it had to equal (or, as-of, not exceed); Closed is false for a row
// that is still forming.
type InvalidRow struct {
	StreamKey
	Found, Want int64
	Closed      bool
}

// Snapshot keeps all mutable contents private. Accessors return independent
// copies; late observations require a new snapshot/research run.
type Snapshot struct {
	id         string
	spec       SnapshotSpec
	rows       map[StreamKey]fstore.VersionRecord
	symbolSIDs map[string]int32
	status     SnapshotStatus
}

func Freeze(spec SnapshotSpec, records []fstore.VersionRecord, requirements []Requirement) (*Snapshot, error) {
	if spec.Universe.Version == "" || spec.VisibilityPolicy == "" || spec.DecisionTime <= 0 {
		return nil, errors.New("factor: snapshot requires universe version, visibility policy and decision time")
	}
	if spec.GridTime == 0 {
		spec.GridTime = spec.DecisionTime
	}
	if spec.GridTime <= 0 || spec.GridTime > spec.DecisionTime {
		return nil, errors.New("factor: logical grid must precede visibility cutoff")
	}
	spec = cloneSpec(spec)
	requirements = slices.Clone(requirements)
	sort.Slice(requirements, func(i, j int) bool {
		a, b := requirements[i], requirements[j]
		if a.SID != b.SID {
			return a.SID < b.SID
		}
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		return a.TimeFrame < b.TimeFrame
	})
	allSIDs := append(append(append(append(slices.Clone(spec.Universe.Reference), spec.Universe.Investable...), spec.Universe.Tradable...), spec.Universe.Evaluation...), spec.Universe.Tracked...)
	for _, sid := range allSIDs {
		if sid <= 0 || spec.SIDMap[sid] == "" {
			return nil, fmt.Errorf("factor: SID %d missing stable symbol mapping", sid)
		}
	}
	symbolSIDs, err := buildSymbolSIDMap(spec.SIDMap)
	if err != nil {
		return nil, err
	}
	asofBarKeys := make(map[StreamKey]bool)
	for _, req := range requirements {
		if req.AsOfLatest && req.TimeFrame != "" && req.TimeFrame != "event" {
			asofBarKeys[StreamKey{req.SID, req.Source, req.TimeFrame}] = true
		}
	}
	snapshot := &Snapshot{spec: spec, rows: make(map[StreamKey]fstore.VersionRecord), symbolSIDs: symbolSIDs}
	if err := snapshot.selectRows(records, asofBarKeys); err != nil {
		return nil, err
	}
	if err := snapshot.classify(requirements); err != nil {
		return nil, err
	}
	snapshot.id, err = fstore.ContentHash(struct {
		Spec         SnapshotSpec
		Rows         map[StreamKey]fstore.VersionRecord
		Requirements []Requirement
	}{spec, snapshot.rows, slices.Clone(requirements)})
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// selectRows keeps, per stream, the newest visible revision of every record, rejecting conflicting duplicates.
func (snapshot *Snapshot) selectRows(records []fstore.VersionRecord, asofBarKeys map[StreamKey]bool) error {
	spec := snapshot.spec
	for _, row := range records {
		if row.Series.TimeFrame == "" || row.Series.Sid <= 0 || row.Revision == 0 {
			return errors.New("factor: invalid snapshot stream identity; non-periodic sources must declare timeframe=event")
		}
		if row.EventTime > spec.GridTime || row.AvailableAt > spec.DecisionTime || (spec.ReplayTime != 0 && row.IngestedAt > spec.ReplayTime) {
			continue
		}
		if row.SourceVersion != spec.SourceVersions[row.Series.Source] || spec.Schemas[row.Series.Source] == "" {
			return fmt.Errorf("factor: undeclared source/schema version %s", row.Series.Source)
		}
		key := StreamKey{row.Series.Sid, row.Series.Source, row.Series.TimeFrame}
		if asofBarKeys[key] && isUnclosedAsOfBar(row, spec.GridTime) {
			continue
		}
		previous, exists := snapshot.rows[key]
		if exists && (previous.EventTime > row.EventTime || (previous.EventTime == row.EventTime && previous.Revision > row.Revision)) {
			continue
		}
		copy, err := fstore.CloneRecord(row)
		if err != nil {
			return err
		}
		if exists && previous.EventTime == row.EventTime && previous.Revision == row.Revision {
			a, err := fstore.ContentHash(previous)
			if err != nil {
				return err
			}
			b, err := fstore.ContentHash(copy)
			if err != nil {
				return err
			}
			if a != b {
				return errors.New("factor: conflicting snapshot revision")
			}
		}
		snapshot.rows[key] = copy
	}
	return nil
}

// classify compares the selected rows with the requirements and fills the readiness status.
func (snapshot *Snapshot) classify(requirements []Requirement) error {
	spec := snapshot.spec
	expected := make(map[StreamKey]bool)
	sourceSet := make(map[string]bool)
	for _, required := range requirements {
		if required.SID <= 0 || required.Source == "" || required.TimeFrame == "" || required.EventTime > spec.GridTime || required.MaxAge < 0 {
			return errors.New("factor: invalid barrier requirement")
		}
		key := StreamKey{required.SID, required.Source, required.TimeFrame}
		if expected[key] {
			return errors.New("factor: duplicate snapshot requirement")
		}
		expected[key] = true
		sourceSet[required.Source] = true
		snapshot.status.Expected = append(snapshot.status.Expected, key)
		row, arrived := snapshot.rows[key]
		if !arrived {
			continue
		}
		snapshot.status.Arrived = append(snapshot.status.Arrived, key)
		invalid := false
		if required.AsOfLatest {
			invalid = row.EventTime > required.EventTime || (required.MaxAge > 0 && required.EventTime-row.EventTime > required.MaxAge)
		} else {
			invalid = row.EventTime != required.EventTime || !row.Series.Closed
		}
		if invalid {
			snapshot.status.Invalid = append(snapshot.status.Invalid, key)
			snapshot.status.InvalidRows = append(snapshot.status.InvalidRows, InvalidRow{StreamKey: key, Found: row.EventTime, Want: required.EventTime, Closed: row.Series.Closed})
		}
	}
	for source := range sourceSet {
		snapshot.status.Sources = append(snapshot.status.Sources, source)
	}
	sort.Strings(snapshot.status.Sources)
	sortStreams(snapshot.status.Expected)
	sortStreams(snapshot.status.Arrived)
	sortStreams(snapshot.status.Invalid)
	snapshot.status.Ready = len(requirements) > 0 && len(snapshot.status.Expected) == len(snapshot.status.Arrived) && len(snapshot.status.Invalid) == 0
	return nil
}

func sortStreams(keys []StreamKey) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].SID != keys[j].SID {
			return keys[i].SID < keys[j].SID
		}
		if keys[i].Source != keys[j].Source {
			return keys[i].Source < keys[j].Source
		}
		return keys[i].TimeFrame < keys[j].TimeFrame
	})
}
func (s *Snapshot) ID() string         { return s.id }
func (s *Snapshot) Spec() SnapshotSpec { return cloneSpec(s.spec) }
func (s *Snapshot) Status() SnapshotStatus {
	v := s.status
	v.Expected = slices.Clone(v.Expected)
	v.Arrived = slices.Clone(v.Arrived)
	v.Invalid = slices.Clone(v.Invalid)
	v.InvalidRows = slices.Clone(v.InvalidRows)
	v.Sources = slices.Clone(v.Sources)
	return v
}
func (s *Snapshot) Row(sid int32, source, timeframe string) (fstore.VersionRecord, bool) {
	row, ok := s.rows[StreamKey{sid, source, timeframe}]
	if !ok {
		return fstore.VersionRecord{}, false
	}
	copy, err := fstore.CloneRecord(row)
	if err != nil {
		panic(err)
	}
	return copy, true
}
func (s *Snapshot) Numeric(sid int32, source, timeframe, field string) Numeric {
	row, ok := s.rows[StreamKey{sid, source, timeframe}]
	if !ok {
		return Number(nil, field)
	}
	return Number(row.Series.Values, field)
}
