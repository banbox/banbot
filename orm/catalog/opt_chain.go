package catalog

import (
	"fmt"
	"math"
	"sort"

	"github.com/banbox/banbot/orm"
)

// UnderlyingOf returns the instrument an option is written on: the stored UnderlyingSid, else the venue's raw
// underlying id (Rules.Underlying) looked up in the option's own scope and then among the option venue's
// aliases. nil when the instrument is no option or its underlying is not in the catalog.
func (s *Catalog) UnderlyingOf(ins *orm.Instrument) *orm.Instrument {
	if s == nil || ins == nil || ins.Kind != orm.KindOption {
		return nil
	}
	if ins.UnderlyingSid > 0 {
		if u := s.BySID(ins.UnderlyingSid); u != nil {
			return u
		}
	}
	raw := ins.Rules.Underlying
	if raw == "" {
		return nil
	}
	if u := s.Get(ins.Scope, raw); u != nil && u.ID != ins.ID {
		return u
	}
	if venue := s.VenueOf(ins); venue != "" {
		if u := s.ByAlias(venue, raw); u != nil && u.ID != ins.ID {
			return u
		}
	}
	return nil
}

// OptionChainQuery selects the listed options of one underlying at a point in time. Zero fields do not filter.
type OptionChainQuery struct {
	UnderlyingSid int32
	// AtMS is the evaluation time: only options listed by then and not yet expired are returned (a contract
	// listed later, or delisted earlier, is invisible; the chain is point-in-time).
	AtMS int64
	// ExpiryFromMS <= expiry <= ExpiryToMS (milliseconds).
	ExpiryFromMS, ExpiryToMS int64
	// StrikeLow <= strike <= StrikeHigh.
	StrikeLow, StrikeHigh float64
	// MoneynessLow <= strike / UnderlyingPrice <= MoneynessHigh. Needs UnderlyingPrice, the underlying's price
	// at the bar end the caller is evaluating at (use an as-of read of the underlying's bars).
	MoneynessLow, MoneynessHigh float64
	UnderlyingPrice             float64
	// Right restricts to "call" or "put" (OptType values).
	Right string
}

// OptionContract is one entry of a chain.
type OptionContract struct {
	Instrument *orm.Instrument
	Strike     float64
	Right      string
	ExpiryMS   int64
	// Moneyness is strike / underlying price, 0 when no underlying price was given.
	Moneyness float64
}

// OptionChain returns the options of q.UnderlyingSid ordered by expiry, strike, then calls before puts. It is
// point-in-time: the result depends only on what the catalog knew was listed at q.AtMS.
func (s *Catalog) OptionChain(q OptionChainQuery) ([]OptionContract, error) {
	if s == nil {
		return nil, fmt.Errorf("option chain: catalog is nil")
	}
	if q.UnderlyingSid <= 0 {
		return nil, fmt.Errorf("option chain: an underlying sid is required")
	}
	if (q.MoneynessLow > 0 || q.MoneynessHigh > 0) && !(q.UnderlyingPrice > 0) {
		return nil, fmt.Errorf("option chain: a moneyness window needs the underlying price at the evaluation time")
	}
	if math.IsNaN(q.UnderlyingPrice) || math.IsInf(q.UnderlyingPrice, 0) {
		return nil, fmt.Errorf("option chain: invalid underlying price %v", q.UnderlyingPrice)
	}
	s.mu.RLock()
	all := make([]*orm.Instrument, 0, len(s.idSymbols))
	for _, ins := range s.idSymbols {
		if ins.Kind == orm.KindOption {
			all = append(all, ins)
		}
	}
	s.mu.RUnlock()
	var out []OptionContract
	for _, ins := range all {
		if !s.writtenOn(ins, q.UnderlyingSid) {
			continue
		}
		if q.AtMS > 0 {
			if ins.ListMs > q.AtMS || (ins.DelistMs > 0 && q.AtMS >= ins.DelistMs) || (ins.Expiry > 0 && q.AtMS >= ins.Expiry) {
				continue
			}
		}
		if q.Right != "" && ins.OptType != q.Right {
			continue
		}
		if (q.ExpiryFromMS > 0 && ins.Expiry < q.ExpiryFromMS) || (q.ExpiryToMS > 0 && ins.Expiry > q.ExpiryToMS) {
			continue
		}
		if (q.StrikeLow > 0 && ins.Strike < q.StrikeLow) || (q.StrikeHigh > 0 && ins.Strike > q.StrikeHigh) {
			continue
		}
		var m float64
		if q.UnderlyingPrice > 0 {
			m = ins.Strike / q.UnderlyingPrice
		}
		if (q.MoneynessLow > 0 && m < q.MoneynessLow) || (q.MoneynessHigh > 0 && m > q.MoneynessHigh) {
			continue
		}
		out = append(out, OptionContract{Instrument: ins, Strike: ins.Strike, Right: ins.OptType, ExpiryMS: ins.Expiry, Moneyness: m})
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.ExpiryMS != b.ExpiryMS {
			return a.ExpiryMS < b.ExpiryMS
		}
		if a.Strike != b.Strike {
			return a.Strike < b.Strike
		}
		if a.Right != b.Right {
			return a.Right == "call"
		}
		return a.Instrument.ID < b.Instrument.ID
	})
	return out, nil
}

func (s *Catalog) writtenOn(ins *orm.Instrument, underlying int32) bool {
	if ins.UnderlyingSid == underlying {
		return true
	}
	if ins.UnderlyingSid == 0 {
		u := s.UnderlyingOf(ins)
		return u != nil && u.ID == underlying
	}
	return false
}

// UnderlyingLinks returns the instruments (copies) whose UnderlyingSid is not what the catalog resolves from
// their raw underlying id, with the sid filled in: the edits a sync persists.
func (s *Catalog) UnderlyingLinks() []*orm.Instrument {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	var opts []*orm.Instrument
	for _, ins := range s.idSymbols {
		if ins.Kind == orm.KindOption && ins.Rules.Underlying != "" {
			opts = append(opts, ins)
		}
	}
	s.mu.RUnlock()
	var out []*orm.Instrument
	for _, ins := range opts {
		if u := s.UnderlyingOf(ins); u != nil && u.ID != ins.UnderlyingSid {
			next := ins.Clone()
			next.UnderlyingSid = u.ID
			out = append(out, next)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
