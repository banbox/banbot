package advice

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
)

// Match says how a replayed point matched the recording. Only Exact and Drifted come with a record; every
// other value is no action.
type Match int

const (
	Miss       Match = iota // no record, or other market data
	Exact                   // same market data and account state
	Drifted                 // same market data, other account state or limits
	NotInForce              // recorded, but no answer is visible and unexpired at that time
)

// Replay is a loaded recording. It is immutable.
type Replay struct {
	records []Record
	byKey   map[string][]Record // by ask time
	posture map[postureKey]*postureHistory
}

type postureHistory struct {
	visible []Record // by visible time
	newest  []Record // newest[i] is the latest question among visible[:i+1]
}

// LoadReplay reads the JSONL export of one account. It rejects a file whose trailer or digest does not fit, times no
// engine can have written, and answers that do not support their verdict (every ok record is validated again, against
// the bounds in its input). That finds a cut, damaged or casually edited file. It proves nothing about a file whose
// author computed the digest again: a recording is only as trustworthy as where it comes from.
func LoadReplay(r io.Reader) (*Replay, error) {
	records, err := readExport(r)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for i := range records {
		rec := &records[i]
		switch {
		case rec.SchemaVersion != SchemaVersion:
			return nil, fmt.Errorf("advice: recording entry %d has schema version %d, want %d", i+1, rec.SchemaVersion, SchemaVersion)
		case rec.ID == "" || rec.Key == "" || rec.Key != rec.Point.Key():
			return nil, fmt.Errorf("advice: recording entry %d is damaged", i+1)
		case seen[rec.ID]:
			return nil, fmt.Errorf("advice: recording entry %d repeats an ID", i+1)
		case rec.Account != records[0].Account:
			return nil, errors.New("advice: the recording mixes accounts, export one account")
		case rec.Identity != records[0].Identity:
			return nil, errors.New("advice: the recording mixes bots, export one bot")
		}
		seen[rec.ID] = true
		if err := verify(rec); err != nil {
			return nil, fmt.Errorf("advice: recording entry %d: %w", i+1, err)
		}
	}
	slices.SortFunc(records, func(a, b Record) int {
		return cmp.Or(cmp.Compare(a.AskedMS, b.AskedMS), cmp.Compare(a.VisibleAtMS, b.VisibleAtMS), cmp.Compare(a.ID, b.ID))
	})
	return index(records), nil
}

func readExport(r io.Reader) ([]Record, error) {
	var records []Record
	digest := sha256.New()
	in := bufio.NewReader(r)
	for n := 1; ; n++ {
		line, readErr := in.ReadBytes('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, fmt.Errorf("advice: recording entry %d: %w", n, readErr)
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			return nil, errors.New("advice: the recording is cut: no trailer")
		}
		var entry struct {
			Record
			trailerLine
		}
		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, fmt.Errorf("advice: recording entry %d: %w", n, err)
		}
		if entry.Trailer == nil {
			records = append(records, entry.Record)
			digest.Write(append(line, '\n'))
			continue
		}
		if entry.Trailer.Records != len(records) {
			return nil, fmt.Errorf("advice: the recording holds %d entries, its trailer says %d", len(records), entry.Trailer.Records)
		}
		if entry.Trailer.SHA256 != hex.EncodeToString(digest.Sum(nil)) {
			return nil, errors.New("advice: the recording was changed after its export: the digest does not match")
		}
		if rest, err := io.ReadAll(in); err != nil || len(bytes.TrimSpace(rest)) > 0 {
			return nil, errors.New("advice: data after the trailer of the recording")
		}
		return records, nil
	}
}

// verify replaces the stored verdict by what the stored answer supports.
func verify(rec *Record) error {
	if rec.Status != StatusOK {
		rec.Verdict, rec.Reason = Verdict{}, ""
		return nil
	}
	if rec.AskedMS <= 0 || rec.AnsweredMS < rec.AskedMS || rec.VisibleAtMS < rec.AnsweredMS || rec.ExpiresAtMS <= rec.VisibleAtMS {
		return errors.New("impossible time range")
	}
	if rec.Kind == KindPosture && rec.ExpiresAtMS-rec.VisibleAtMS > MaxPostureTTL.Milliseconds() {
		return fmt.Errorf("a posture valid for more than %s", MaxPostureTTL)
	}
	var bounds Bounds
	if rec.Kind != KindPosture {
		var msg userMessage
		if err := json.Unmarshal([]byte(rec.InputJSON), &msg); err != nil {
			return fmt.Errorf("input: %w", err)
		}
		bounds = msg.Bounds
	}
	a, v, err := rec.Apply(bounds)
	rec.Verdict, rec.Reason = v, a.Reason
	return err
}

func index(records []Record) *Replay {
	rp := &Replay{records: records, byKey: map[string][]Record{}, posture: map[postureKey]*postureHistory{}}
	for _, rec := range records {
		rp.byKey[rec.Key] = append(rp.byKey[rec.Key], rec)
		if usablePosture(rec) {
			key := keyOf(rec)
			if rp.posture[key] == nil {
				rp.posture[key] = &postureHistory{}
			}
			rp.posture[key].visible = append(rp.posture[key].visible, rec)
		}
	}
	for _, h := range rp.posture {
		sort.SliceStable(h.visible, func(i, j int) bool { return h.visible[i].VisibleAtMS < h.visible[j].VisibleAtMS })
		for i, rec := range h.visible {
			if i > 0 && olderThan(rec, h.newest[i-1]) {
				rec = h.newest[i-1]
			}
			h.newest = append(h.newest, rec)
		}
	}
	return rp
}

// Records returns the recording ordered by ask time. Verdicts of ok records are verified, others are zero.
func (r *Replay) Records() []Record { return slices.Clone(r.records) }

// Delay returns how long after the close of its bar the first answer to a point became visible. A replay
// looks the point up at its simulated bar close plus this recorded latency.
func (r *Replay) Delay(pt Point) (ms int64, ok bool) {
	for _, rec := range r.byKey[pt.Key()] {
		if rec.VisibleAtMS < rec.ExpiresAtMS {
			return rec.VisibleAtMS - pt.BarEndMS, true
		}
	}
	return 0, false
}

// Lookup returns the record of a point that is in force at nowMS (visible_at <= nowMS < expires_at), which
// is the decision time plus the recorded latency (see Delay). When a point was asked more than once, the
// earliest ask in force counts, one with the same account state first; a later ask never overrides it. A
// record of any status is returned: one that was not ok replays as no action. Use Record.Apply to obtain
// the verdict under current bounds.
func (r *Replay) Lookup(pt Point, f Frozen, nowMS int64) (Record, Match) {
	match, drifted := Miss, Record{}
	for _, rec := range r.byKey[pt.Key()] {
		if rec.MarketHash != f.MarketHash {
			continue
		}
		if match == Miss {
			match = NotInForce
		}
		if nowMS < rec.VisibleAtMS || nowMS >= rec.ExpiresAtMS {
			continue
		}
		if rec.AccountHash == f.AccountHash {
			return rec, Exact
		}
		if match != Drifted {
			match, drifted = Drifted, rec
		}
	}
	return drifted, match
}

// Proposal returns the record that answers a proposal. A proposal belongs to its bar, so no time is looked at:
// among the records of the point with the same market data one whose answer was in force is preferred, then one
// with the same account state, then the earliest ask. Exact and Drifted tell those two apart; NotInForce is a
// record whose answer never was in force (ReasonCode says why), and only Miss comes without a record.
func (r *Replay) Proposal(pt Point, f Frozen) (Record, Match) {
	best, match := Record{}, Miss
	for _, rec := range r.byKey[pt.Key()] {
		if rec.MarketHash != f.MarketHash {
			continue
		}
		found := NotInForce
		if rec.VisibleAtMS < rec.ExpiresAtMS {
			if found = Drifted; rec.AccountHash == f.AccountHash {
				return rec, Exact
			}
		}
		if match == Miss || match == NotInForce && found == Drifted {
			best, match = rec, found
		}
	}
	return best, match
}

// PostureAt returns the posture in force at nowMS under the same rules as Timeline.At, counting the
// records of every mode.
func (r *Replay) PostureAt(policy, instrument string, nowMS int64) (Record, PostureState) {
	return r.PostureAtSide(policy, instrument, "", nowMS)
}

// PostureAtSide is PostureAt under the rules of Timeline.AtSide.
func (r *Replay) PostureAtSide(policy, instrument, side string, nowMS int64) (Record, PostureState) {
	return combinedPosture(policy, instrument, side, func(key postureKey) (Record, PostureState) {
		h := r.posture[key]
		if h == nil {
			return Record{}, PostureNone
		}
		i := sort.Search(len(h.visible), func(i int) bool { return h.visible[i].VisibleAtMS > nowMS })
		if i == 0 {
			return Record{}, PostureNotYetVisible
		}
		if nowMS >= h.newest[i-1].ExpiresAtMS {
			return Record{}, PostureExpired
		}
		return h.newest[i-1], PostureActive
	})
}

// Coverage returns the time from the first posture becoming visible to the last one expiring, for an
// instrument including the AllInstruments postures. A time inside it without a posture is a gap of the
// recording run; a time outside was not recorded.
func (r *Replay) Coverage(policy, instrument string) (fromMS, toMS int64, ok bool) {
	for _, rec := range r.records {
		if usablePosture(rec) && rec.Policy == policy && (rec.Instrument == instrument || rec.Instrument == AllInstruments) {
			if !ok || rec.VisibleAtMS < fromMS {
				fromMS = rec.VisibleAtMS
			}
			toMS, ok = max(toMS, rec.ExpiresAtMS), true
		}
	}
	return fromMS, toMS, ok
}
