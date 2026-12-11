package data

import (
	"slices"
	"sync"

	"github.com/banbox/banbot/orm"
	"go.uber.org/zap"
)

// Bars whose price band is unknown. The bar family of an instrument may carry the price band of the trading
// day (orm.BarFamily.LimitBandFields, e.g. limit_up / limit_down of the stock family). Those columns are filled
// from a venue capability when bars are downloaded; a bar stored without them (the venue cannot serve them, the
// request failed and the enrichment gap is still pending, or the bar came from a live feed) carries NULL.
// NULL means UNKNOWN, never "no limit": a consumer that matches orders must not treat such a bar as unbounded.
//
// The feeder notes every instrument that delivers such a bar outside warm-up, once per run, here. Outside live
// mode it also logs one warning per instrument.

// limitGapSet is the set of instruments that delivered a traded bar without its price band.
type limitGapSet struct {
	mu   sync.Mutex
	sids map[int32]struct{}
}

// add records sid and reports whether it was new.
func (s *limitGapSet) add(sid int32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sids[sid]; ok {
		return false
	}
	if s.sids == nil {
		s.sids = make(map[int32]struct{})
	}
	s.sids[sid] = struct{}{}
	return true
}

func (s *limitGapSet) has(sid int32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.sids[sid]
	return ok
}

func (s *limitGapSet) list() []int32 {
	s.mu.Lock()
	out := make([]int32, 0, len(s.sids))
	for sid := range s.sids {
		out = append(out, sid)
	}
	s.mu.Unlock()
	slices.Sort(out)
	return out
}

// MissingLimitSids returns the ids of the instruments that, in this run, delivered at least one closed bar
// outside warm-up whose bar family has price-band columns but whose band was NULL or absent, ascending. The set
// is shared by the per-market views of the dependency set (EnableScopes); it is empty for a dependency set
// built as a literal, whose feeders only answer for themselves (Feeder.LimitMissing).
func (d *RuntimeDeps) MissingLimitSids() []int32 {
	if d == nil || d.limitGaps == nil {
		return nil
	}
	return d.limitGaps.list()
}

// LimitMissing reports whether sid is in MissingLimitSids.
func (d *RuntimeDeps) LimitMissing(sid int32) bool {
	return d != nil && d.limitGaps != nil && d.limitGaps.has(sid)
}

// Feeder states of the price-band check.
const (
	limitBandUnknown = iota // family not inspected yet
	limitBandNone           // the family has no price-band columns, or the instrument is reference data
	limitBandWatch          // every traded bar is checked
	limitBandMissing        // a bar without its band was seen and reported
)

// LimitMissing reports whether this feeder delivered a closed bar outside warm-up without its price band.
func (f *Feeder) LimitMissing() bool {
	return f != nil && f.limitBand == limitBandMissing
}

// noteLimitBand checks a closed, traded bar for its price band and reports the first one that lacks it: a
// warning once per instrument and run, and the instrument joins RuntimeDeps.MissingLimitSids. Families without
// price-band columns cost one comparison per bar.
func (f *Feeder) noteLimitBand(evt *orm.DataSeries) {
	switch f.limitBand {
	case limitBandNone, limitBandMissing:
		return
	case limitBandUnknown:
		f.limitCols = f.Instrument.BarFamily().LimitBandFields()
		if len(f.limitCols) == 0 || (f.deps != nil && f.deps.IsReference(f.Instrument)) {
			f.limitBand = limitBandNone
			return
		}
		f.limitBand = limitBandWatch
	}
	missing := ""
	for _, name := range f.limitCols {
		if val, ok := evt.Values[name]; !ok || val == nil {
			missing = name
			break
		}
	}
	if missing == "" {
		return
	}
	f.limitBand = limitBandMissing
	if f.deps != nil && f.deps.limitGaps != nil && !f.deps.limitGaps.add(f.ID) {
		// another feeder of the instrument reported it
		return
	}
	if f.deps.isLive() {
		// live bars are never enriched: the set answers for them, a warning per instrument would be noise
		return
	}
	f.deps.logger().Warn("bars carry no price limits: the price band is unknown (not absent) for this instrument",
		zap.String("pair", f.Symbol), zap.Int32("sid", f.ID), zap.String("tf", evt.TimeFrame),
		zap.Int64("bar", evt.TimeMS), zap.String("column", missing))
}
