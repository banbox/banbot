package report

import (
	"bytes"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/olekukonko/tablewriter"
	"github.com/olekukonko/tablewriter/renderer"
	"github.com/olekukonko/tablewriter/tw"
)

type RowPart struct {
	WinCount              int                `json:"winCount"`
	OrderNum              int                `json:"orderNum"`
	ProfitSum             float64            `json:"profitSum"`
	ProfitPctSum          float64            `json:"profitPctSum"`
	CostSum               float64            `json:"costSum"`
	Durations             []int              `json:"-"`
	Orders                []*ormo.InOutOrder `json:"-"`
	Sharpe                float64            `json:"sharpe"` // 夏普比率
	Sortino               float64            `json:"sortino"`
	UlcerIndex            *float64           `json:"ulcerIndex"`
	UlcerPerformanceIndex *float64           `json:"ulcerPerformanceIndex"`
	UlcerSource           string             `json:"ulcerSource,omitempty"`
	// FXUnavailable lists the settlement currencies of the group without an FX rate to the base currency: their
	// orders are not in the money sums (ProfitSum, CostSum) and not in the measures.
	FXUnavailable []string `json:"fxUnavailable"`
}

// RowItem is one report group. Market, Asset and Settle are the group's dimension values (market label, asset
// class, settlement currency) on the pair groups and on the group of the same dimension; ProfitShare is the group's
// share of the summed profit of its group list (marketGrps, assetGrps, settleGrps, policyGrps). All four are
// omitted when empty.
type RowItem struct {
	Title       string  `json:"title"`
	Market      string  `json:"market,omitempty"`
	Asset       string  `json:"asset,omitempty"`
	Settle      string  `json:"settle,omitempty"`
	ProfitShare float64 `json:"profitShare,omitempty"`
	RowPart
}

func RenderTable(heads []string, rows [][]string, align tw.Align) string {
	var b bytes.Buffer
	cfg := tw.Rendition{
		Borders: tw.Border{Left: tw.On, Top: tw.Off, Right: tw.On, Bottom: tw.Off},
	}
	table := tablewriter.NewTable(&b,
		tablewriter.WithRenderer(renderer.NewMarkdown(cfg)),
		tablewriter.WithConfig(tablewriter.Config{
			Header: tw.CellConfig{
				Alignment: tw.CellAlignment{Global: align},
			},
			Row: tw.CellConfig{
				Alignment: tw.CellAlignment{Global: align},
			},
			Footer: tw.CellConfig{
				Alignment: tw.CellAlignment{Global: align},
			},
		}),
	)
	table.Header(heads)
	table.Bulk(rows)
	table.Render()
	return b.String()
}

func PrintGroups(groups []*RowItem, title string, measure bool, extHeads []string, prcGrp func([]*ormo.InOutOrder) []string) string {
	heads := []string{title, "Count", "Avg Profit %", "Tot Profit %", "Sum Profit", "Duration(h'm)", "Win Rate"}
	if measure {
		heads = append(heads, "Sharpe/Sortino", "Ulcer Index / UPI (daily order equity)")
	}
	if len(extHeads) > 0 {
		heads = append(heads, extHeads...)
	}
	var rows [][]string
	for _, sta := range groups {
		grpCount := len(sta.Orders)
		numText := strconv.Itoa(grpCount)
		avgProfit := strconv.FormatFloat(sta.ProfitPctSum*100/float64(grpCount), 'f', 2, 64)
		totProfit := strconv.FormatFloat(sta.ProfitSum*100/sta.CostSum, 'f', 2, 64)
		sumProfit := strconv.FormatFloat(sta.ProfitSum, 'f', 2, 64)
		duraText := KMeansDurations(sta.Durations, 3)
		winRate := strconv.FormatFloat(float64(sta.WinCount)*100/float64(grpCount), 'f', 1, 64) + "%"
		row := []string{sta.Title, numText, avgProfit, totProfit, sumProfit, duraText, winRate}
		if measure {
			sharpeStr := strconv.FormatFloat(sta.Sharpe, 'f', 2, 64)
			sortinoStr := strconv.FormatFloat(sta.Sortino, 'f', 2, 64)
			row = append(row, sharpeStr+" / "+sortinoStr)
			row = append(row, FormatUlcer(sta.UlcerIndex, true)+" / "+FormatUlcer(sta.UlcerPerformanceIndex, false))
		}
		if prcGrp != nil {
			cols := prcGrp(sta.Orders)
			row = append(row, cols...)
		}
		rows = append(rows, row)
	}
	return RenderTable(heads, rows, tw.AlignCenter)
}

func KMeansDurations(durations []int, num int) string {
	slices.Sort(durations)
	diffNum := 1
	for i, val := range durations[1:] {
		if val != durations[i] {
			diffNum += 1
		}
	}
	if diffNum < num {
		if len(durations) == 0 {
			return ""
		}
		num = diffNum
	}
	var d = make([]float64, 0, len(durations))
	for _, dura := range durations {
		d = append(d, float64(dura))
	}
	var res = stats.KMeansVals(d, num)
	if res == nil {
		return ""
	}
	var b strings.Builder
	for _, grp := range res.Clusters {
		grpNum := len(grp.Items)
		var coord int
		if grpNum == 1 {
			coord = int(math.Round(grp.Items[0]))
		} else {
			coord = int(math.Round(grp.Center))
		}
		if coord < 60 {
			b.WriteString(strconv.Itoa(coord))
			b.WriteString("s")
		} else {
			mins := coord / 60
			hours := mins / 60
			lmins := mins % 60
			b.WriteString(strconv.Itoa(hours))
			if hours <= 99 {
				b.WriteString("'")
				b.WriteString(strconv.Itoa(lmins))
			}
		}
		b.WriteString("/")
		b.WriteString(strconv.Itoa(grpNum))
		b.WriteString("  ")
	}
	return b.String()
}

// FormatSteady prints a Steady score (stats.CalcSteadyScore); N/A when it is undefined.
func FormatSteady(value *float64) string {
	if value == nil {
		return "N/A"
	}
	return strconv.FormatFloat(*value, 'f', 3, 64)
}

func FormatUlcer(value *float64, percent bool) string {
	if value == nil {
		return "N/A"
	}
	text := strconv.FormatFloat(*value, 'f', 3, 64)
	if percent {
		text += "%"
	}
	return text
}

func SortTfMap(intMap map[string]int) string {
	arr := make([]*core.StrInt64, 0, len(intMap))
	for k, v := range intMap {
		arr = append(arr, &core.StrInt64{
			Str: k, Int: int64(v),
		})
	}
	sort.Slice(arr, func(i, j int) bool {
		if arr[i].Int != arr[j].Int {
			return arr[i].Int > arr[j].Int
		}
		return arr[i].Str < arr[j].Str
	})
	tfArr := make([]string, len(arr))
	for i, v := range arr {
		tfArr[i] = v.Str
	}
	return strings.Join(tfArr, "/")
}
