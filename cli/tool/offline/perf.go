package offline

import (
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/shopspring/decimal"
	"go.uber.org/zap"
)

// PerfOptions are the inputs of CalcFilePerfs: In is a CSV/XLSX file, InType "ratio" marks return series
// (anything else is a price series), TimeFrames[0] is the sampling interval when the dates cannot tell.
type PerfOptions struct {
	In         string
	Out        string
	InType     string
	TimeFrames []string
}

/*
CalcFilePerfs calc sharpe/sortino ratio for input data
*/
func CalcFilePerfs(opts PerfOptions) *errs.Error {
	return CalcFilePerfsWithLogger(opts, log.L())
}

func CalcFilePerfsWithLogger(opts PerfOptions, logger *zap.Logger) *errs.Error {
	if logger == nil {
		logger = zap.NewNop()
	}
	path := opts.In
	if path == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--in is required")
	}
	if opts.Out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	ext := strings.ToLower(filepath.Ext(path))
	var rows [][]string
	var err *errs.Error
	if ext == ".csv" {
		rows, err = fsx.ReadCSV(path)
	} else if ext == ".xlsx" {
		rows, err = readXlsx(path, "")
	} else {
		return errs.NewMsg(errs.CodeRunTime, "invalid file type: %s, expect csv/xlsx", ext)
	}
	if err != nil {
		return err
	}
	if len(rows) <= 1 {
		logger.Warn("file empty, skip CalcFilePerfs", zap.Int("rowNum", len(rows)))
		return nil
	}
	var names = rows[0]
	var startCol = 1
	isPrice := opts.InType != "ratio"
	var cols [][]string
	for range names {
		cols = append(cols, make([]string, 0, len(rows)))
	}
	for _, row := range rows {
		for i, text := range row {
			cols[i] = append(cols[i], text)
		}
	}
	// convert string to Decimal for all cols
	var colData [][]decimal.Decimal
	for _, col := range cols[startCol:] {
		data := make([]decimal.Decimal, 0, len(col)+2)
		for _, text := range col[1:] {
			val, _ := decimal.NewFromString(text)
			data = append(data, val)
		}
		colData = append(colData, data)
	}
	if isPrice {
		var resData [][]decimal.Decimal
		val1 := decimal.NewFromInt(1)
		val0 := decimal.NewFromInt(0)
		for _, col := range colData {
			var res []decimal.Decimal
			for i, v := range col {
				if i == 0 {
					continue
				}
				pv := col[i-1]
				if pv.Equal(val0) {
					res = append(res, val0)
				} else {
					res = append(res, v.Div(pv).Sub(val1))
				}
			}
			resData = append(resData, res)
		}
		colData = resData
	}
	// calculate sharpe/sortino
	type Col struct {
		name            string
		data            []decimal.Decimal
		raw             []string
		ulcerIndex, upi *float64
		steady          *float64
	}
	var items []*Col
	val0 := decimal.NewFromInt(0)
	// The annualisation comes from the sampling of the file itself (observations per elapsed year), so a
	// session-calendar series (about 243 trading days) is not counted as 252 or 365 and an intraday one is not
	// counted as daily. When the dates and timeframe say nothing, the ratios are per period.
	annual := FilePerfYears(rows, opts.TimeFrames, !isPrice) > 0
	if !annual {
		logger.Warn("file sampling unknown, sharpe/sortino are per-period (not annualized)")
	}
	for i, col := range colData {
		periods := FilePerfPeriods(len(col), FilePerfYears(rows, opts.TimeFrames, !isPrice))
		sharpe, err_ := stats.DecSharpeRatioAdv(col, val0, periods, annual, false)
		if err_ != nil {
			return errs.New(errs.CodeRunTime, err_)
		}
		sortino, err_ := stats.DecSortinoRatioAdv(col, val0, periods, annual, false)
		if err_ != nil {
			sortino = decimal.NewFromFloat(0)
		}
		nav := make([]float64, 0, len(cols[startCol+i]))
		for _, text := range cols[startCol+i][1:] {
			value, parseErr := strconv.ParseFloat(text, 64)
			if parseErr != nil {
				value = math.NaN()
			}
			nav = append(nav, value)
		}
		years := FilePerfYears(rows, opts.TimeFrames, !isPrice)
		ui, upi, _ := stats.CalcUlcerPerformance(nav, years, 0)
		if !isPrice {
			ui, upi, _ = stats.CalcUlcerPerformanceByReturns(nav, years, 0)
		}
		// the Steady score reads a value curve: returns are compounded from 1
		curve := nav
		if !isPrice {
			curve = make([]float64, 0, len(nav)+1)
			curve = append(curve, 1)
			for _, ret := range nav {
				curve = append(curve, curve[len(curve)-1]*(1+ret))
			}
		}
		var steady *float64
		if score, ok := stats.CalcSteadyScore(curve); ok {
			steady = &score
		}
		items = append(items, &Col{
			name:       names[startCol+i],
			data:       append(col, sharpe, sortino),
			raw:        cols[startCol+i][1:],
			ulcerIndex: ui, upi: upi, steady: steady,
		})
	}
	// sort columns by sharpe ratio
	slices.SortFunc(items, func(a, b *Col) int {
		av := a.data[len(a.data)-2]
		bv := b.data[len(b.data)-2]
		sub, _ := av.Sub(bv).Float64()
		return int(sub * 100)
	})
	var outRows [][]string
	var heads = []string{""}
	for _, item := range items {
		heads = append(heads, item.name)
	}
	outRows = append(outRows, heads)
	rowId := 0
	for {
		row := make([]string, 0, len(items)+2)
		row = append(row, rows[rowId+1][0])
		for _, item := range items {
			row = append(row, item.raw[rowId])
		}
		outRows = append(outRows, row)
		rowId += 1
		if rowId >= len(items[0].raw) {
			row = make([]string, 0, len(items)+2)
			row = append(row, "sharpe")
			for _, item := range items {
				row = append(row, item.data[len(item.data)-2].String())
			}
			outRows = append(outRows, row)
			row = make([]string, 0, len(items)+2)
			row = append(row, "sortino")
			for _, item := range items {
				row = append(row, item.data[len(item.data)-1].String())
			}
			outRows = append(outRows, row)
			for _, metric := range []string{"steady", "ulcerIndex", "upi"} {
				row = []string{metric}
				for _, item := range items {
					value := item.ulcerIndex
					switch metric {
					case "upi":
						value = item.upi
					case "steady":
						value = item.steady
					}
					text := "N/A"
					if value != nil {
						text = strconv.FormatFloat(*value, 'g', -1, 64)
					}
					row = append(row, text)
				}
				outRows = append(outRows, row)
			}
			break
		}
	}
	return fsx.WriteCsvFile(opts.Out, outRows, false)
}

// filePerfPeriods is the number of observations per year of a series of n returns spanning years (0 = unknown,
// 1: no annualisation).
func FilePerfPeriods(n int, years float64) int {
	if n <= 0 || years <= 0 {
		return 1
	}
	return max(1, int(math.Round(float64(n)/years)))
}

// Price inputs span the first through last observation. Return inputs need an
// extra baseline interval; infer it only from uniform dates or an explicit TF.
func FilePerfYears(rows [][]string, timeFrames []string, returns bool) float64 {
	if len(rows) < 3 {
		return 0
	}
	first, err1 := btime.ParseTimeMS(rows[1][0])
	last, err2 := btime.ParseTimeMS(rows[len(rows)-1][0])
	if err1 == nil && err2 == nil && last > first {
		span := last - first
		if returns {
			step := span / int64(len(rows)-2)
			for i := 2; i < len(rows); i++ {
				prev, e1 := btime.ParseTimeMS(rows[i-1][0])
				cur, e2 := btime.ParseTimeMS(rows[i][0])
				if e1 != nil || e2 != nil || cur-prev != step {
					return 0
				}
			}
			span += step
		}
		return float64(span) / (stats.UlcerYearDays * 86400000)
	}
	if len(timeFrames) == 1 {
		seconds, err := utils2.ParseTimeFrame(timeFrames[0])
		if err == nil && seconds > 0 {
			intervals := len(rows) - 2
			if returns {
				intervals++
			}
			return float64(intervals) * float64(seconds) / (stats.UlcerYearDays * 86400)
		}
	}
	return 0
}
