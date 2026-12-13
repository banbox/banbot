package goods

import (
	"context"
	"math"
	"math/rand"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

func (f *AgeFilter) Apply(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if f.Min == 0 && f.Max == 0 {
		return symbols, nil
	}
	if deps == nil {
		return nil, errNoContext(f.Name)
	}
	state, exchange, coreState := deps.Symbols, deps.Exchange, deps.Core
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for age filter")
	}
	if f.AllowEmpty && coreState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime core state is required for age filter with allow_empty")
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for age filter")
	}
	dayMs := int64(utils2.TFToSecs("1d") * 1000)
	result := make([]string, 0, len(symbols))
	exInfo := exchange.Info()
	var exsMap map[int32]*orm.Instrument
	if deps.Market != nil {
		exsMap = state.ListMarket(deps.Market)
	} else {
		exsMap = state.ListSession(exInfo.ID, exInfo.MarketType)
	}
	var sess *storage.Queries
	var conn *pgxpool.Conn
	var err *errs.Error
	if deps.Storage != nil {
		sess, conn, err = deps.Storage.Conn(context.Background())
	} else {
		sess, conn, err = state.Conn(context.Background())
	}
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	pairMap := make(map[string]*orm.Instrument)
	for _, exs := range exsMap {
		pairMap[exs.Symbol] = exs
	}
	careMap := make(map[int32]*orm.Instrument)
	for _, p := range symbols {
		if exs, ok := pairMap[p]; ok {
			careMap[exs.ID] = exs
		} else {
			return nil, errs.NewMsg(errs.CodeSymbolInvalid, "unknown %v", p)
		}
	}
	err = download.EnsureListDatesWithStateAndOptions(sess, state, exchange, careMap, nil,
		storage.NewKlineRuntimeOptions(deps.Core, deps.ConfigView(), runtimeFilterNow(deps, timeMS), deps.Storage))
	if err != nil {
		return nil, err
	}
	minStartMS := timeMS - dayMs*int64(f.Min)
	valids := make(map[string]bool)
	for _, exs := range careMap {
		if exs.ListMs > 0 {
			days := int((timeMS - exs.ListMs) / dayMs)
			if f.Max > 0 && days > f.Max {
				continue
			} else if f.Min > 0 && days < f.Min {
				if f.AllowEmpty {
					coreState.SetPairBanUntil(exs.ID, minStartMS)
				} else {
					continue
				}
			}
			valids[exs.Symbol] = true
		} else {
			log.Info("listMs is empty", zap.String("key", exs.Symbol))
		}
		// ListMs=0表示尚未开始交易
	}
	for _, p := range symbols {
		if _, ok := valids[p]; ok {
			result = append(result, p)
		}
	}
	return result, nil
}

func (f *SpreadFilter) Apply(_ *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return symbols, nil
}

// Apply drops the blocked instruments. With a market scope the configured names resolve like every configured
// name (catalog.Catalog.MarketSymbol): a full symbol or a short name of the market; a name the market does not know
// blocks nothing there. Without one only the exact names are blocked.
func (f *BlockFilter) Apply(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if len(f.Pairs) == 0 {
		return symbols, nil
	}
	blocked := make(map[string]bool, len(f.Pairs))
	for _, name := range f.Pairs {
		blocked[name] = true
		if deps == nil || deps.Market == nil || deps.Symbols == nil {
			continue
		}
		var prefer []string
		if cfg := deps.ConfigView(); cfg != nil {
			prefer = cfg.QuoteCurrencies()
		}
		if symbol, err := deps.Symbols.MarketSymbol(deps.Market, name, prefer...); err == nil {
			blocked[symbol] = true
		}
	}
	res := make([]string, 0, len(symbols))
	for _, s := range symbols {
		if !blocked[s] {
			res = append(res, s)
		}
	}
	return res, nil
}

func (f *OffsetFilter) Apply(_ *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	res := slices.Clone(symbols)
	if f.Reverse {
		slices.Reverse(res)
	}
	if f.Offset >= len(res) {
		res = res[:0]
	} else if f.Offset > 0 {
		res = res[f.Offset:]
	}
	if f.Rate > 0 && f.Rate < 1 {
		num := int(math.Round(float64(len(res)) * f.Rate))
		res = res[:num]
	}
	if f.Limit > 0 && f.Limit < len(res) {
		res = res[:f.Limit]
	}
	return res, nil
}

func (f *ShuffleFilter) Apply(_ *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	res := slices.Clone(symbols)
	rand.New(rand.NewSource(int64(f.Seed))).Shuffle(len(res), func(i, j int) {
		res[i], res[j] = res[j], res[i]
	})
	return res, nil
}
