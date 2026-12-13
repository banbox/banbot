package data

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/symbols"
)

// symbolInfoIn names one stored symbol by its sid.
type symbolInfoIn struct {
	ID int32 `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Symbol ID (sid) from list_symbols"`
}

type symbolInfoOut struct {
	Symbol     *base.SymbolView `json:"symbol"`
	SRanges    []*orm.SRange    `json:"sranges"`
	AdjFactors []*orm.AdjInfo   `json:"adjFactors"`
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

// offsetPage is the page of items that start at offset of total rows; the cursor is the next offset.
func offsetPage[T any](items []T, offset, total int64) op.Page[T] {
	page := op.Page[T]{Items: items}
	if page.Items == nil {
		page.Items = []T{}
	}
	if n := int64(len(items)); n > 0 && offset+n < total {
		page.NextCursor = op.IntCursor(offset + n)
	}
	return page
}

func (s *Handlers) getSymbolInfoOp(ctx context.Context, in symbolInfoIn) (symbolInfoOut, error) {
	// the sid names the instrument, the instrument its market: no venue is selected by the client
	deps, err := s.DataForSID(in.ID)
	if err != nil {
		return symbolInfoOut{}, err
	}
	detail, readErr := symbols.ReadDetail(ctx, deps, in.ID)
	if readErr != nil {
		return symbolInfoOut{}, readErr
	}
	return symbolInfoOut{Symbol: base.NewSymbolView(deps.Symbols, detail.Symbol), SRanges: detail.SRanges, AdjFactors: detail.AdjFactors}, nil
}

func (s *Handlers) getSymbolGapsOp(ctx context.Context, in symbolGapsIn) (symbolGapsOut, error) {
	deps, err := s.DataForSID(in.ID)
	if err != nil {
		return symbolGapsOut{}, err
	}
	offset, cursorErr := op.ParseIntCursor(in.Cursor)
	if cursorErr != nil {
		return symbolGapsOut{}, cursorErr
	}
	ranges, total, readErr := symbols.ReadGaps(ctx, deps, symbols.GapQuery{Sid: in.ID, TimeFrame: in.TimeFrame,
		StartMS: in.StartMS, EndMS: in.EndMS, Offset: int(offset), Limit: in.Limit})
	if readErr != nil {
		return symbolGapsOut{}, readErr
	}
	return symbolGapsOut{Page: offsetPage(ranges, offset, total), Total: total}, nil
}

func (s *Handlers) getSymbolDataOp(ctx context.Context, in symbolDataIn) (symbolDataOut, error) {
	deps, err := s.DataForSID(in.ID)
	if err != nil {
		return symbolDataOut{}, err
	}
	rows, readErr := symbols.ReadBars(ctx, deps, symbols.BarQuery{Sid: in.ID, TimeFrame: in.TimeFrame, StartMS: in.StartMS, EndMS: in.EndMS, Limit: in.Limit})
	return symbolDataOut{Data: rows}, readErr
}

// SymbolOps are the stored-symbol reads of the dev server.
func (s *Handlers) SymbolOps() []op.Op {
	read := func(name, path, summary string, paging *op.Paging) op.Meta {
		return op.Meta{Name: name, Path: path, Summary: summary, Level: op.Read, Idempotent: true, Paging: paging}
	}
	return []op.Op{
		common.Bind(s, read("get_symbol_info", "/symbol_info", "Read one symbol with its stored data ranges and adjustment factors. Use it before a download or repair to see what already exists", nil), s.getSymbolInfoOp),
		common.Bind(s, read("get_symbol_gaps", "/symbol_gaps", "List missing-data intervals of one symbol and timeframe. Use it to decide what to download; page with next_cursor", &op.Paging{Max: 1000, Default: 20}), s.getSymbolGapsOp),
		common.Bind(s, read("list_symbols", "/symbols", "List symbols in SID order; page with the returned next_cursor", &op.Paging{Max: 5000, Default: 20}), s.listSymbols),
		common.Bind(s, read("get_symbol_data", "/symbol_data", "Read stored OHLCV rows of one symbol as [time_ms, open, high, low, close, volume]", &op.Paging{Max: 5000, Default: 100}), s.getSymbolDataOp),
	}
}
