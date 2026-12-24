package advice

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
)

// Match says how a replayed point matched the recording.
type Match int

const (
	Miss    Match = iota // no record, or other market data
	Exact                // same market data and account state
	Drifted              // same market data, other account state or limits
)

// Replay is a loaded recording. It is immutable.
type Replay struct {
	records []Record
	byKey   map[string]Record
	posture map[postureKey][]Record // usable postures by visible time
}

// LoadReplay reads the JSONL export of one account. When a point was asked more than once, the last ask
// counts.
func LoadReplay(r io.Reader) (*Replay, error) {
	rp := &Replay{byKey: map[string]Record{}, posture: map[postureKey][]Record{}}
	dec := json.NewDecoder(r)
	for line := 1; ; line++ {
		var rec Record
		err := dec.Decode(&rec)
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("advice: recording entry %d: %w", line, err)
		}
		switch {
		case rec.SchemaVersion != SchemaVersion:
			return nil, fmt.Errorf("advice: recording entry %d has schema version %d, want %d", line, rec.SchemaVersion, SchemaVersion)
		case rec.ID == "" || rec.Key != rec.Point.Key():
			return nil, fmt.Errorf("advice: recording entry %d is damaged", line)
		case len(rp.records) > 0 && rec.Account != rp.records[0].Account:
			return nil, errors.New("advice: the recording mixes accounts, export one account")
		}
		if usablePosture(rec) {
			// PostureAt hands out the stored verdict, so take it from the answer and not from the file.
			if _, rec.Verdict, err = Validate(KindPosture, []byte(rec.ResponseText), Bounds{}); err != nil {
				return nil, fmt.Errorf("advice: recording entry %d: %w", line, err)
			}
		}
		rp.records = append(rp.records, rec)
	}
	slices.SortStableFunc(rp.records, func(a, b Record) int { return cmp.Compare(a.AskedMS, b.AskedMS) })
	for _, rec := range rp.records {
		rp.byKey[rec.Key] = rec
		if usablePosture(rec) {
			key := postureKey{rec.Policy, rec.Instrument}
			rp.posture[key] = append(rp.posture[key], rec)
		}
	}
	for _, list := range rp.posture {
		sort.SliceStable(list, func(i, j int) bool { return list[i].VisibleAtMS < list[j].VisibleAtMS })
	}
	return rp, nil
}

// Records returns the recording ordered by ask time.
func (r *Replay) Records() []Record { return slices.Clone(r.records) }

// Lookup returns the record of a point. A record of any status is returned: one that was not ok replays
// as no action. On Miss the record is zero. Use Record.Apply to obtain the verdict under current bounds.
func (r *Replay) Lookup(pt Point, f Frozen) (Record, Match) {
	rec, ok := r.byKey[pt.Key()]
	switch {
	case !ok || rec.MarketHash != f.MarketHash:
		return Record{}, Miss
	case rec.AccountHash != f.AccountHash:
		return rec, Drifted
	}
	return rec, Exact
}

// PostureAt returns the posture in force at nowMS under the same rules as Timeline.At.
func (r *Replay) PostureAt(policy, instrument string, nowMS int64) (Record, bool) {
	return combinedPosture(instrument, func(ins string) (Record, bool) {
		list := r.posture[postureKey{policy, ins}]
		i := sort.Search(len(list), func(i int) bool { return list[i].VisibleAtMS > nowMS })
		if i == 0 || nowMS >= list[i-1].ExpiresAtMS {
			return Record{}, false
		}
		return list[i-1], true
	})
}

// Coverage returns the time from the first posture becoming visible to the last one expiring, for an
// instrument including the AllInstruments postures. A time inside it without a posture is a gap of the
// recording run; a time outside was not recorded.
func (r *Replay) Coverage(policy, instrument string) (fromMS, toMS int64, ok bool) {
	for _, ins := range []string{instrument, AllInstruments} {
		for _, rec := range r.posture[postureKey{policy, ins}] {
			if !ok || rec.VisibleAtMS < fromMS {
				fromMS = rec.VisibleAtMS
			}
			toMS, ok = max(toMS, rec.ExpiresAtMS), true
		}
	}
	return fromMS, toMS, ok
}
