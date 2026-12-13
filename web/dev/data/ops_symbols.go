package data

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/web/workspace/devapi"
	"strings"

	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/symbols"
)

// symbolInfoIn names one stored symbol by its sid.
type symbolInfoIn struct {
	ID int32 `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Symbol ID (sid) from list_symbols"`
}

type symbolGapsIn struct {
	ID        int32  `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Symbol ID (sid) from list_symbols"`
	TimeFrame string `json:"timeframe,omitempty" query:"tf" validate:"tf" jsonschema:"Timeframe whose coverage gaps are listed"`
	StartMS   int64  `json:"start_ms,omitempty" query:"start" validate:"gte=0"`
	EndMS     int64  `json:"end_ms,omitempty" query:"end" validate:"gte=0"`
	op.PageIn
}

func (in *symbolGapsIn) Validate() error {
	if in.EndMS != 0 && in.EndMS <= in.StartMS {
		return op.Invalid("end_ms", "expected end_ms after start_ms")
	}
	return nil
}

type symbolGapsOut struct {
	op.Page[*orm.SRange]
	Total int64 `json:"total"`
}

type symbolDataIn struct {
	ID        int32  `json:"id" query:"id" validate:"required,gt=0"`
	TimeFrame string `json:"timeframe" query:"tf" validate:"required,tf"`
	StartMS   int64  `json:"start_ms,omitempty" query:"start"`
	EndMS     int64  `json:"end_ms,omitempty" query:"end"`
	Limit     int    `json:"limit,omitempty" query:"limit"`
}

type symbolDataOut struct {
	Data [][]float64 `json:"data"`
}

// symbolListIn filters and pages the instruments of the runtime in SID order.
type symbolListIn struct {
	op.PageIn
	// Market is a market label of the runtime; empty = every market.
	Market string `json:"market,omitempty" query:"market" jsonschema:"Market label of this runtime; empty lists every market"`
	Symbol string `json:"symbol,omitempty" query:"symbol" jsonschema:"Case-insensitive substring of the symbol name"`
	Settle string `json:"settle,omitempty" query:"settle" jsonschema:"Settle currency"`
}

// symbolListOut is one page of instruments; Total counts every match, not only this page.
type symbolListOut struct {
	symbols.Page
	Market  string           `json:"market"`
	Markets []core.MarketRef `json:"markets"`
}

// SymbolOps are the stored-symbol reads of the dev server. The sid names the instrument, the instrument its
// market: no venue is selected by the client.
func (s *Handlers) SymbolOps() []op.Op {
	read := func(name, path, summary string, paging *op.Paging) op.Meta {
		return op.Meta{Name: name, Path: path, Summary: summary, Level: op.Read, Idempotent: true, Paging: paging}
	}
	return []op.Op{
		devapi.Bind(s, read("get_symbol_info", "/symbol_info", "Read one symbol with its stored data ranges and adjustment factors. Use it before a download or repair to see what already exists", nil),
			func(ctx context.Context, in symbolInfoIn) (symbols.InfoView, error) {
				deps, err := s.DataForSID(in.ID)
				if err != nil {
					return symbols.InfoView{}, err
				}
				return symbols.ReadInfo(ctx, deps, in.ID)
			}),
		devapi.Bind(s, read("get_symbol_gaps", "/symbol_gaps", "List missing-data intervals of one symbol and timeframe. Use it to decide what to download; page with next_cursor", &op.Paging{Max: 1000, Default: 20}),
			func(ctx context.Context, in symbolGapsIn) (symbolGapsOut, error) {
				deps, err := s.DataForSID(in.ID)
				if err != nil {
					return symbolGapsOut{}, err
				}
				page, total, readErr := symbols.GapsPage(ctx, deps, symbols.GapQuery{Sid: in.ID, TimeFrame: in.TimeFrame,
					StartMS: in.StartMS, EndMS: in.EndMS, Limit: in.Limit}, in.Cursor)
				return symbolGapsOut{Page: page, Total: total}, readErr
			}),
		devapi.Bind(s, read("list_symbols", "/symbols", "List symbols in SID order; page with the returned next_cursor", &op.Paging{Max: 5000, Default: 20}), s.listSymbols),
		devapi.Bind(s, read("get_symbol_data", "/symbol_data", "Read stored OHLCV rows of one symbol as [time_ms, open, high, low, close, volume]", &op.Paging{Max: 5000, Default: 100}),
			func(ctx context.Context, in symbolDataIn) (symbolDataOut, error) {
				deps, err := s.DataForSID(in.ID)
				if err != nil {
					return symbolDataOut{}, err
				}
				rows, readErr := symbols.ReadBars(ctx, deps, symbols.BarQuery{Sid: in.ID, TimeFrame: in.TimeFrame, StartMS: in.StartMS, EndMS: in.EndMS, Limit: in.Limit})
				return symbolDataOut{Data: rows}, readErr
			}),
	}
}

// listSymbols pages the instruments of the selected market, or of every market of the runtime.
func (s *Handlers) listSymbols(_ context.Context, in symbolListIn) (symbolListOut, error) {
	in.Market = strings.TrimSpace(in.Market)
	if s.Symbols() == nil {
		return symbolListOut{}, fmt.Errorf("dev server symbol state is required")
	}
	selected := s.Markets().List()
	if in.Market != "" {
		market, err := s.Market(in.Market, "list symbols")
		if err != nil {
			return symbolListOut{}, err
		}
		selected = []*exgmarket.MarketCtx{market}
	}
	page, err := symbols.SearchPage(s.Data, selected, in.Symbol, in.Settle, in.Cursor, in.Limit)
	return symbolListOut{Page: page, Market: in.Market, Markets: s.MarketRefs()}, err
}
