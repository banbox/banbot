package report

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/olekukonko/tablewriter/tw"
)

// OrderExtreme is the best or worst order of a run.
type OrderExtreme struct {
	Profit float64
	Rate   float64 // profit rate (0.05 = 5%)
}

// Summary is the plain-value input of the metrics table printed at the end of a back-test.
type Summary struct {
	From, To                        string // formatted run window
	MaxOpenOrders, Orders, BarNum   int
	TotalInvest, FinBalance         float64
	FinWithdraw, TotProfit          float64
	TotProfitPct, TotFee, TotCost   float64
	MaxReal, MinReal                float64
	ShowDrawDownPct, MaxDrawDownPct float64
	ShowDrawDownVal, MaxDrawDownVal float64
	MaxFundOccup, MaxOccupForPair   float64
	TfHits                          map[string]int
	WinRatePct                      float64
	Sharpe, Sortino                 float64
	UlcerIndex, UlcerPerformance    *float64
	Steady                          *float64
	// FundShortage is "rejects / reduced" text; empty hides the row.
	FundShortage string
	// ReturnUnavailable replaces the investment and the return rates with n/a and this reason.
	ReturnUnavailable string
	Liquidated        bool
	LiquidatedSymbol  string
	LiquidatedAt      string
	AnnualDays        float64
	// AnnualReturnPct is nil with AnnualReturnReason; AnnualReturnDays are the observation days it compounds over.
	AnnualReturnPct    *float64
	AnnualReturnDays   int
	AnnualReturnReason string
	FXUnavailable      []string
	RejectCounts       map[string]int
	Best, Worst        *OrderExtreme // nil without orders
}

// annualReturn is the "Annual Return %" cell: the rate with its convention (observation days / days per year), or
// n/a with the reason.
func (s Summary) annualReturn() string {
	if s.AnnualReturnPct == nil {
		return fmt.Sprintf("n/a (%s, %d obs days)", cmp.Or(s.AnnualReturnReason, "no_observations"), s.AnnualReturnDays)
	}
	return fmt.Sprintf("%s%% (%d obs days, %s/yr)", strconv.FormatFloat(*s.AnnualReturnPct, 'f', 1, 64),
		s.AnnualReturnDays, strconv.FormatFloat(cmp.Or(s.AnnualDays, float64(calendar.AnnualWindowDays)), 'f', 1, 64))
}

// Table renders the Metric / Value table.
func (s Summary) Table() string {
	totalInvest := strconv.FormatFloat(s.TotalInvest, 'f', 0, 64)
	totProfitPct := strconv.FormatFloat(s.TotProfitPct, 'f', 1, 64) + "%"
	avfProfit, avgCost := "n/a", "n/a"
	if s.Orders > 0 {
		avfProfit = strconv.FormatFloat(s.TotProfitPct*100/float64(s.Orders), 'f', 2, 64) + "%"
		avgCost = strconv.FormatFloat(s.TotCost/float64(s.Orders), 'f', 2, 64)
	}
	if s.ReturnUnavailable != "" {
		totalInvest, avfProfit = "n/a ("+s.ReturnUnavailable+")", "n/a"
		totProfitPct = totalInvest
	}
	drawDownRate := strconv.FormatFloat(s.ShowDrawDownPct, 'f', 2, 64) + "%"
	realDrawDown := strconv.FormatFloat(s.MaxDrawDownPct, 'f', 2, 64) + "%"
	drawDownVal := strconv.FormatFloat(s.ShowDrawDownVal, 'f', 0, 64)
	realDrawVal := strconv.FormatFloat(s.MaxDrawDownVal, 'f', 0, 64)
	sharpeStr := strconv.FormatFloat(s.Sharpe, 'f', 2, 64)
	sortinoStr := strconv.FormatFloat(s.Sortino, 'f', 2, 64)
	rows := [][]string{
		{"Backtest From", s.From},
		{"Backtest To", s.To},
		{"Max Open Orders", strconv.Itoa(s.MaxOpenOrders)},
		{"Total Orders/BarNum", fmt.Sprintf("%v/%v", s.Orders, s.BarNum)},
		{"Total Investment", totalInvest},
		{"Final Balance", strconv.FormatFloat(s.FinBalance, 'f', 2, 64)},
		{"Final WithDraw", strconv.FormatFloat(s.FinWithdraw, 'f', 2, 64)},
		{"Absolute Profit", strconv.FormatFloat(s.TotProfit, 'f', 2, 64)},
		{"Total Profit %", totProfitPct},
		{"Annual Return %", s.annualReturn()},
		{"Total Fee", strconv.FormatFloat(s.TotFee, 'f', 2, 64)},
		{"Avg Profit %", avfProfit},
		{"Total Cost", strconv.FormatFloat(s.TotCost, 'f', 2, 64)},
		{"Avg Cost", avgCost},
	}
	rows2 := [][]string{
		{"Max Assets", strconv.FormatFloat(s.MaxReal, 'f', 1, 64)},
		{"Min Assets", strconv.FormatFloat(s.MinReal, 'f', 1, 64)},
		{"Max DrawDown", fmt.Sprintf("%v / %v", drawDownRate, realDrawDown)},
		{"Max DrawDown Value", fmt.Sprintf("%v / %v", drawDownVal, realDrawVal)},
		{"Max Fund Occupy", strconv.FormatFloat(s.MaxFundOccup, 'f', 0, 64)},
		{"Max Occupy by Pair", strconv.FormatFloat(s.MaxOccupForPair, 'f', 0, 64)},
		{"TimeFrames", SortTfMap(s.TfHits)},
		{"Win Rate", strconv.FormatFloat(s.WinRatePct, 'f', 1, 64) + "%"},
		{"Steady", FormatSteady(s.Steady)},
		{"Sharpe/Sortino", sharpeStr + " / " + sortinoStr},
		{"Ulcer Index", FormatUlcer(s.UlcerIndex, true)},
	}
	if s.FundShortage != "" {
		rows2 = append(rows2, []string{"Fund Shortage (rej/cut)", s.FundShortage})
	}
	if s.Liquidated {
		rows2 = append(rows2, []string{"Liquidated", fmt.Sprintf("%s at %s", s.LiquidatedSymbol, s.LiquidatedAt)})
	}
	if s.AnnualDays != 0 && s.AnnualDays != calendar.AnnualWindowDays {
		rows2 = append(rows2, []string{"Trading Days / Year", strconv.FormatFloat(s.AnnualDays, 'f', 1, 64)})
	}
	if len(s.FXUnavailable) > 0 {
		rows2 = append(rows2, []string{"FX Unavailable (excluded)", strings.Join(s.FXUnavailable, ",")})
	}
	if len(s.RejectCounts) > 0 {
		codes := colls.KeysOfMap(s.RejectCounts)
		slices.Sort(codes)
		parts := make([]string, 0, len(codes))
		for _, code := range codes {
			parts = append(parts, fmt.Sprintf("%s=%d", code, s.RejectCounts[code]))
		}
		rows2 = append(rows2, []string{"Rejections", strings.Join(parts, " ")})
	}
	if s.Best != nil && s.Worst != nil {
		rows = append(rows, []string{"Best Order", strconv.FormatFloat(s.Best.Profit, 'f', 1, 64) + "  " + strconv.FormatFloat(s.Best.Rate*100, 'f', 1, 64) + "%"})
		rows = append(rows, []string{"Worst Order", strconv.FormatFloat(s.Worst.Profit, 'f', 1, 64) + "  " + strconv.FormatFloat(s.Worst.Rate*100, 'f', 1, 64) + "%"})
	}
	rows = append(rows, rows2...)
	return RenderTable([]string{"Metric", "Value"}, rows, tw.AlignRight)
}

// DrawdownRow is one drawdown interval of the drawdown table.
type DrawdownRow struct {
	StartMS, StopMS       int64
	StartValue, StopValue float64
	Change                float64
}

// DrawdownTable renders the losing drawdown intervals ("" when none); dateStr formats timestamps.
func DrawdownTable(items []DrawdownRow, dateStr func(ms int64, layout string) string) string {
	heads := []string{"Start Time", "Start Value", "Lowest Time", "Lowest Value", "Drawdown Value"}
	var rows [][]string
	for _, dd := range items {
		if dd.Change >= 0 {
			continue
		}
		rows = append(rows, []string{
			dateStr(dd.StartMS, core.DefaultDateFmt), strconv.FormatFloat(dd.StartValue, 'f', 2, 64),
			dateStr(dd.StopMS, core.DefaultDateFmt), strconv.FormatFloat(dd.StopValue, 'f', 2, 64),
			strconv.FormatFloat(dd.Change, 'f', 2, 64)})
	}
	if len(rows) == 0 {
		return ""
	}
	return RenderTable(heads, rows, tw.AlignCenter)
}

// Section is one titled block of the console report.
type Section struct {
	Title string
	Text  string
}

// Compose joins the non-empty sections under centred "=" titles (the title bar is as wide as the first table line).
func Compose(sections []Section, tail string) string {
	var b strings.Builder
	for _, s := range sections {
		if s.Text == "" {
			continue
		}
		width := strings.Index(s.Text, "\n")
		b.WriteString(textx.PadCenter(s.Title, width, "="))
		b.WriteString("\n")
		b.WriteString(s.Text)
		b.WriteString("\n")
	}
	b.WriteString(tail)
	return b.String()
}
