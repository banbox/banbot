// Package symbols reads what the research servers show about a stored symbol: its coverage ranges and
// adjustment factors, the gaps of one timeframe and the OHLCV rows as chart values. The functions take the data
// dependencies of the market that serves the symbol and know nothing of HTTP.
package symbols

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/orm/download"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Connect opens a storage session of deps bound to its series catalog and exchange; release the connection after use.
func Connect(ctx context.Context, deps *data.RuntimeDeps) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	if deps == nil || deps.Storage == nil {
		return nil, nil, errs.NewMsg(errs.CodeParamRequired, "dev server storage is required")
	}
	sess, conn, err := deps.Storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return ormCatalog.On(sess).WithSeriesCatalog(deps.Symbols).WithExchange(deps.Venue()).WithKlineRuntimeOptions(deps.KlineOptions()), conn, nil
}

// Detail is one symbol with its stored data ranges and, for a combined symbol, its adjustment factors.
type Detail struct {
	Symbol     *orm.Instrument
	SRanges    []*orm.SRange
	AdjFactors []*orm.AdjInfo
}

// ReadDetail reads the symbol sid with its stored ranges and adjustment factors.
func ReadDetail(ctx context.Context, deps *data.RuntimeDeps, sid int32) (Detail, error) {
	if deps.Symbols == nil {
		return Detail{}, fmt.Errorf("dev server symbol state is required")
	}
	symbol := deps.Symbols.BySID(sid)
	if symbol == nil {
		return Detail{}, errs.NewMsg(errs.CodeDataNotFound, "symbol not found: %d", sid)
	}
	sess, conn, err := Connect(ctx, deps)
	if err != nil {
		return Detail{}, err
	}
	defer conn.Release()
	sranges, err2 := ormSeries.On(sess).ListSRangesBySid(ctx, sid)
	if err2 != nil {
		return Detail{}, err2
	}
	detail := Detail{Symbol: symbol, SRanges: sranges}
	if symbol.Combined {
		adjs, adjErr := download.On(sess).GetAdjs(ctx, sid)
		if adjErr != nil {
			return Detail{}, adjErr
		}
		detail.AdjFactors = adjs
	}
	return detail, nil
}

// GapQuery selects the missing-data intervals of one symbol and timeframe; Offset and Limit page through them.
type GapQuery struct {
	Sid            int32
	TimeFrame      string
	StartMS, EndMS int64
	Offset, Limit  int
}

// ReadGaps lists the intervals of the symbol that hold no data and the total number of such intervals.
func ReadGaps(ctx context.Context, deps *data.RuntimeDeps, q GapQuery) ([]*orm.SRange, int64, error) {
	sess, conn, err := Connect(ctx, deps)
	if err != nil {
		return nil, 0, err
	}
	defer conn.Release()
	// bars are stored per instrument family and stored timeframe (bar_<family>_<tf>)
	ins := deps.Symbols.BySID(q.Sid)
	if ins == nil {
		return nil, 0, errs.NewMsg(errs.CodeParamInvalid, "unknown symbol id %d", q.Sid)
	}
	storageTF, err2 := ormSeries.PhysicalKlineStorageTimeframe(q.TimeFrame)
	if err2 != nil {
		return nil, 0, err2
	}
	hasData := false
	ranges, total, findErr := ormSeries.On(sess).FindSRanges(ctx, ormSeries.FindSRangesArgs{
		Sid: q.Sid, Table: ins.BarTable(storageTF), TimeFrame: storageTF,
		Start: q.StartMS, Stop: q.EndMS, Offset: q.Offset, Limit: q.Limit, HasData: &hasData,
	})
	if findErr != nil {
		return nil, 0, findErr
	}
	return ranges, total, nil
}

// BarQuery selects stored rows of one symbol and timeframe. An open range reads from the earliest stamp.
type BarQuery struct {
	Sid            int32
	TimeFrame      string
	StartMS, EndMS int64
	Limit          int
}

// ReadBars reads the finished rows as [time_ms, open, high, low, close, volume] values.
func ReadBars(ctx context.Context, deps *data.RuntimeDeps, q BarQuery) ([][]float64, error) {
	if q.Limit <= 0 {
		q.Limit = 100
	}
	start := q.StartMS
	if start <= 0 && q.EndMS <= 0 {
		start = core.MSMinStamp
	}
	sess, conn, err := Connect(ctx, deps)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	if deps.Symbols == nil {
		return nil, fmt.Errorf("dev server symbol state is required")
	}
	rows, err2 := ormSeries.On(sess).Read(ctx, ormSeries.ReadRequest{Ins: deps.Symbols.BySID(q.Sid), TimeFrame: q.TimeFrame,
		StartMS: start, EndMS: q.EndMS, Limit: q.Limit, WithUnfinished: false})
	if err2 != nil {
		return nil, err2
	}
	result := make([][]float64, len(rows))
	for i, row := range rows {
		if row == nil {
			return nil, errs.NewMsg(core.ErrInvalidBars, "series row is nil")
		}
		vals := make([]float64, 0, 6)
		vals = append(vals, float64(row.TimeMS))
		for _, read := range []func() (float64, error){row.OpenValue, row.HighValue, row.LowValue, row.CloseValue, row.VolumeValue} {
			v, err := read()
			if err != nil {
				return nil, errs.New(core.ErrInvalidBars, err)
			}
			vals = append(vals, v)
		}
		result[i] = vals
	}
	return result, nil
}

// Coverage reads one page of stored series coverage with the total of all matches.
func Coverage(ctx context.Context, deps *data.RuntimeDeps, args ormSeries.ListSeriesRangeSummariesArgs) ([]*orm.SeriesRangeSummary, int64, error) {
	if deps == nil {
		return nil, 0, errs.NewMsg(errs.CodeParamRequired, "dev server data dependencies are required")
	}
	sess, conn, err := Connect(ctx, deps)
	if err != nil {
		return nil, 0, err
	}
	defer conn.Release()
	rows, total, err2 := ormSeries.On(sess).ListSeriesRangeSummaries(ctx, args)
	if err2 != nil {
		return nil, 0, err2
	}
	return rows, total, nil
}

// Search lists the instruments of the given markets whose symbol contains symbol (case-insensitive)
// and whose settle currency (the quote when unset) equals settle (any when empty), in SID order. It
// returns the page of up to limit+1 instruments after afterID and the total of all matches; the
// extra row tells whether another page follows.
func Search(catalog *ormCatalog.Catalog, markets []*exgmarket.MarketCtx, symbol, settle string, afterID int64, limit int) ([]*orm.Instrument, int) {
	all := make(map[int32]*orm.Instrument)
	for _, market := range markets {
		for sid, ins := range catalog.ListMarket(market) {
			if _, ok := all[sid]; !ok {
				all[sid] = ins
			}
		}
	}
	low := strings.ToLower(symbol)
	filtered := make([]*orm.Instrument, 0, len(all))
	for _, ins := range all {
		if low != "" && !strings.Contains(strings.ToLower(ins.Symbol), low) {
			continue
		}
		have := ins.Settle
		if have == "" {
			have = ins.Quote
		}
		if settle != "" && have != settle {
			continue
		}
		filtered = append(filtered, ins)
	}
	sort.Slice(filtered, func(i, j int) bool { return filtered[i].ID < filtered[j].ID })
	total := len(filtered)
	if afterID > 0 {
		filtered = filtered[sort.Search(len(filtered), func(i int) bool { return int64(filtered[i].ID) > afterID }):]
	}
	return filtered[:min(len(filtered), limit+1)], total
}
