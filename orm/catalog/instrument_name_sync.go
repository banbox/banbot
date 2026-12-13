package catalog

import (
	"context"
	"slices"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// syncInstrumentNames stores the display names (banexg Market.Names) of the venue's accepted markets under
// source = the venue id. The names are copied as the venue reports them: no language is derived from another and
// nothing is venue specific. Rows that already hold the same name are not written. Names are display data, so a
// failure is logged and never fails the instrument sync; the next sync repeats the diff (a QuestDB visibility
// timeout leaves the written versions in place and the retry finds them).
func (s *Catalog) syncInstrumentNames(ctx context.Context, venueID string, all banexg.MarketMap,
	accepts func(*banexg.Market) (*orm.Instrument, bool), nowMS int64, report *MarketSyncReport) {
	if s.Storage() == nil || s.Storage().ReadOnly() {
		return
	}
	symbols := make([]string, 0, len(all))
	for symbol, mar := range all {
		if len(mar.Names) > 0 {
			symbols = append(symbols, symbol)
		}
	}
	if len(symbols) == 0 {
		return
	}
	slices.Sort(symbols)
	var items []InstrumentName
	for _, symbol := range symbols {
		want, ok := accepts(all[symbol])
		if !ok {
			continue
		}
		cur := s.Get(want.Scope, want.Symbol)
		if cur == nil {
			cur = s.ByAlias(venueID, want.Symbol)
		}
		if cur == nil {
			continue
		}
		for lang, name := range all[symbol].Names {
			items = append(items, InstrumentName{Sid: cur.ID, Lang: lang, Name: name})
		}
	}
	if len(items) == 0 {
		return
	}
	if nowMS == 0 {
		nowMS = btime.UTCStamp()
	}
	q, conn, err := s.Conn(ctx)
	if err != nil {
		log.Warn("instrument names not synced", zap.String("venue", venueID), zap.String("err", err.Short()))
		return
	}
	defer conn.Release()
	n, err := On(q).SaveInstrumentNames(ctx, venueID, items, nowMS)
	report.NamesWritten += n
	if err != nil {
		log.Warn("instrument names not synced", zap.String("venue", venueID), zap.Int("written", n), zap.String("err", err.Short()))
	}
}
