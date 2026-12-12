package dev

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/errs"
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

func (s *DevServer) getSymbolInfoOp(ctx context.Context, in symbolInfoIn) (symbolInfoOut, error) {
	// the sid names the instrument, the instrument its market: no venue is selected by the client
	deps, err := s.dataForSID(in.ID)
	if err != nil {
		return symbolInfoOut{}, err
	}
	symbols := deps.Symbols
	if symbols == nil {
		return symbolInfoOut{}, fmt.Errorf("dev server symbol state is required")
	}
	symbol := symbols.BySID(in.ID)
	if symbol == nil {
		return symbolInfoOut{}, errs.NewMsg(errs.CodeDataNotFound, "symbol not found: %d", in.ID)
	}
	sess, conn, err := dataConnFor(ctx, deps)
	if err != nil {
		return symbolInfoOut{}, err
	}
	defer conn.Release()
	sranges, err2 := sess.ListSRangesBySid(ctx, in.ID)
	if err2 != nil {
		return symbolInfoOut{}, err2
	}
	var adjFactors []*orm.AdjInfo
	if symbol.Combined {
		adjFactors, err = sess.GetAdjs(in.ID)
		if err != nil {
			return symbolInfoOut{}, err
		}
	}
	return symbolInfoOut{Symbol: base.NewSymbolView(symbols, symbol), SRanges: sranges, AdjFactors: adjFactors}, nil
}

func (s *DevServer) getSymbolGapsOp(ctx context.Context, in symbolGapsIn) (symbolGapsOut, error) {
	deps, err := s.dataForSID(in.ID)
	if err != nil {
		return symbolGapsOut{}, err
	}
	sess, conn, err := dataConnFor(ctx, deps)
	if err != nil {
		return symbolGapsOut{}, err
	}
	defer conn.Release()
	// bars are stored per instrument family and stored timeframe (bar_<family>_<tf>)
	ins := deps.Symbols.BySID(in.ID)
	if ins == nil {
		return symbolGapsOut{}, errs.NewMsg(errs.CodeParamInvalid, "unknown symbol id %d", in.ID)
	}
	storageTF, tfErr := orm.PhysicalKlineStorageTimeframe(in.TimeFrame)
	if tfErr != nil {
		return symbolGapsOut{}, tfErr
	}
	offset, cursorErr := op.ParseIntCursor(in.Cursor)
	if cursorErr != nil {
		return symbolGapsOut{}, cursorErr
	}
	hasData := false
	ranges, total, err2 := sess.FindSRanges(orm.FindSRangesArgs{
		Sid: in.ID, Table: ins.BarTable(storageTF), TimeFrame: storageTF,
		Start: in.StartMS, Stop: in.EndMS, Offset: int(offset), Limit: in.Limit, HasData: &hasData,
	})
	if err2 != nil {
		return symbolGapsOut{}, err2
	}
	out := symbolGapsOut{Page: op.Page[*orm.SRange]{Items: ranges}, Total: total}
	if out.Items == nil {
		out.Items = []*orm.SRange{}
	}
	if len(ranges) > 0 && offset+int64(len(ranges)) < total {
		out.NextCursor = op.IntCursor(offset + int64(len(ranges)))
	}
	return out, nil
}

func (s *DevServer) getSymbolDataOp(ctx context.Context, in symbolDataIn) (symbolDataOut, error) {
	limit := in.Limit
	if limit <= 0 {
		limit = 100
	}
	start := in.StartMS
	if start <= 0 && in.EndMS <= 0 {
		start = core.MSMinStamp
	}
	deps, err := s.dataForSID(in.ID)
	if err != nil {
		return symbolDataOut{}, err
	}
	sess, conn, err := dataConnFor(ctx, deps)
	if err != nil {
		return symbolDataOut{}, err
	}
	defer conn.Release()
	if deps.Symbols == nil {
		return symbolDataOut{}, fmt.Errorf("dev server symbol state is required")
	}
	exs := deps.Symbols.BySID(in.ID)
	rows, err := sess.Read(ctx, orm.ReadRequest{Ins: exs, TimeFrame: in.TimeFrame, StartMS: start, EndMS: in.EndMS, Limit: limit, WithUnfinished: false})
	if err != nil {
		return symbolDataOut{}, err
	}
	result := make([][]float64, len(rows))
	for i, row := range rows {
		if row == nil {
			return symbolDataOut{}, errs.NewMsg(core.ErrInvalidBars, "series row is nil")
		}
		vals := make([]float64, 0, 6)
		vals = append(vals, float64(row.TimeMS))
		for _, read := range []func() (float64, error){row.OpenValue, row.HighValue, row.LowValue, row.CloseValue, row.VolumeValue} {
			v, err_ := read()
			if err_ != nil {
				return symbolDataOut{}, errs.New(core.ErrInvalidBars, err_)
			}
			vals = append(vals, v)
		}
		result[i] = vals
	}
	return symbolDataOut{Data: result}, nil
}

// symbolOps are the stored-symbol reads of the dev server.
func (s *DevServer) symbolOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, symbolInfoIn, symbolInfoOut]{
			Meta: op.Meta{Name: "get_symbol_info", Path: "/symbol_info", Level: op.Read, Idempotent: true,
				Summary: "Read one symbol with its stored data ranges and adjustment factors. Use it before a download or repair to see what already exists"},
			Handle: func(ctx context.Context, s *DevServer, in symbolInfoIn) (symbolInfoOut, error) {
				return s.getSymbolInfoOp(ctx, in)
			},
		}.Bind(s),
		op.Operation[*DevServer, symbolGapsIn, symbolGapsOut]{
			Meta: op.Meta{Name: "get_symbol_gaps", Path: "/symbol_gaps", Level: op.Read, Idempotent: true, Paging: &op.Paging{Max: 1000, Default: 20},
				Summary: "List missing-data intervals of one symbol and timeframe. Use it to decide what to download; page with next_cursor"},
			Handle: func(ctx context.Context, s *DevServer, in symbolGapsIn) (symbolGapsOut, error) {
				return s.getSymbolGapsOp(ctx, in)
			},
		}.Bind(s),
		op.Operation[*DevServer, symbolListIn, symbolListOut]{
			Meta: op.Meta{Name: "list_symbols", Path: "/symbols", Level: op.Read, Idempotent: true, Paging: &op.Paging{Max: 5000, Default: 20},
				Summary: "List symbols in SID order; page with the returned next_cursor"},
			Handle: func(ctx context.Context, s *DevServer, in symbolListIn) (symbolListOut, error) {
				return s.listSymbols(ctx, in)
			},
		}.Bind(s),
		op.Operation[*DevServer, symbolDataIn, symbolDataOut]{
			Meta: op.Meta{Name: "get_symbol_data", Path: "/symbol_data", Level: op.Read, Idempotent: true, Paging: &op.Paging{Max: 5000, Default: 100},
				Summary: "Read stored OHLCV rows of one symbol as [time_ms, open, high, low, close, volume]"},
			Handle: func(ctx context.Context, s *DevServer, in symbolDataIn) (symbolDataOut, error) {
				return s.getSymbolDataOp(ctx, in)
			},
		}.Bind(s),
	}
}
