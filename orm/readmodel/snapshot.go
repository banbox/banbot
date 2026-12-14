package readmodel

import (
	"context"
	"slices"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
)

// MarketSnapshot is the `venues.<venue>.market_snapshot` file the stored instrument master of one venue and
// market type describes.
type MarketSnapshot struct {
	Venue      string `json:"venue"`
	MarketType string `json:"market_type"`
	// Data is the file content (JSON) and SHA256 its lowercase hex digest (`market_snapshot_sha256`).
	Data   []byte `json:"-"`
	SHA256 string `json:"sha256"`
	// Markets is the number of markets in the file.
	Markets int `json:"markets"`
	// Pending are the instruments left out because the master holds no facts for them yet (facts_pending).
	Pending []catalog.MasterFactGap `json:"pending"`
}

// MarketSnapshot builds the market snapshot of venue and marketType (spot, linear, inverse or option) from the
// current versions of the instruments the venue lists (scoped to it or aliased by it).
func (r *Reader) MarketSnapshot(ctx context.Context, venue, marketType string) (*MarketSnapshot, error) {
	if venue == "" || !slices.Contains([]string{"spot", "linear", "inverse", "option"}, marketType) {
		return nil, argError("venue and a market type (spot, linear, inverse or option) are required")
	}
	store := catalog.On(r.q)
	aliases, err := store.ListAliases(ctx, venue)
	if err != nil {
		return nil, err
	}
	rawIDs := make(map[int32]string, len(aliases))
	for _, a := range aliases {
		if a.EndMs == 0 {
			rawIDs[a.Sid] = a.RawID
		}
	}
	all, err := store.QueryInstruments(ctx, catalog.InstrumentFilter{})
	if err != nil {
		return nil, err
	}
	var rows []*orm.Instrument
	for _, ins := range all {
		if ins.Scope == venue || rawIDs[ins.ID] != "" {
			rows = append(rows, ins)
		}
	}
	coverage, cerr := calendarstore.On(r.q).ListCalendarCoverage(ctx)
	if cerr != nil {
		return nil, cerr
	}
	templates := make(map[string]string, len(coverage))
	for _, c := range coverage {
		templates[c.ID] = c.Template
	}
	markets, gaps := catalog.BuildMasterMarkets(venue, marketType, rows, rawIDs, templates)
	if len(markets) == 0 && len(gaps) > 0 {
		return nil, argError("%s", catalog.MasterFactsError(venue, gaps).Short())
	}
	data, sum, err := catalog.EncodeMarketSnapshot(venue, marketType, markets)
	if err != nil {
		return nil, argError("%v", err)
	}
	return &MarketSnapshot{Venue: venue, MarketType: marketType, Data: data, SHA256: sum, Markets: len(markets), Pending: nonNilGaps(gaps)}, nil
}

func nonNilGaps(g []catalog.MasterFactGap) []catalog.MasterFactGap {
	if g == nil {
		return []catalog.MasterFactGap{}
	}
	return g
}
