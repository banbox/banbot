package report

import (
	_ "embed"
	"math"
	"os"
	"strconv"
	"strings"

	utils2 "github.com/banbox/banexg/utils"

	"github.com/banbox/banexg/errs"
)

//go:embed lines.html
var LineChartData []byte

//go:embed barStat.html
var BarStatChartData []byte

/*
DumpChart dump a chart html with datasets. draw line chart if tplData is nil
*/
func DumpChart(path, title string, label []string, prec float64, tplData []byte, items []*ChartDs) *errs.Error {
	g := Chart{
		TplData:   tplData,
		Title:     title,
		Labels:    label,
		Precision: prec,
		Datasets:  items,
	}
	return g.DumpFile(path)
}

func (g *Chart) Dump() ([]byte, *errs.Error) {
	var err_ error
	for _, it := range g.Datasets {
		col := make([]float64, 0, len(it.Data))
		prevId := 0
		for i, v := range it.Data {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				continue
			} else if prevId+1 < i {
				for j := prevId + 1; j < i; j++ {
					col = append(col, v)
				}
			}
			prevId = i
			if g.Precision > 0 {
				v, err_ = utils2.PrecFloat64(v, g.Precision, true, utils2.PrecModeSignifDigits)
				if err_ != nil {
					return nil, errs.New(errs.CodeRunTime, err_)
				}
			}
			col = append(col, v)
		}
		it.Data = col
	}
	if len(g.TplData) == 0 {
		g.TplData = LineChartData
	}
	content := string(g.TplData)
	data, err_ := utils2.Marshal(g)
	if err_ != nil {
		return nil, errs.New(errs.CodeMarshalFail, err_)
	}
	content = strings.Replace(content, "{'inject': 1}", string(data), 1)
	return []byte(content), nil
}

func (g *Chart) DumpFile(path string) *errs.Error {
	data, err := g.Dump()
	if err != nil {
		return err
	}
	err_ := os.WriteFile(path, data, 0644)
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	return nil
}

// DumpBarStat generate bar chart for data Distribution Statistics 生成数据分布的条形图
func DumpBarStat(path, title string, maxNum int, data []float64) *errs.Error {
	if len(data) == 0 {
		return nil
	}

	minVal, maxVal := math.MaxFloat64, -math.MaxFloat64
	for _, v := range data {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
	}

	interval := (maxVal - minVal) / float64(maxNum)
	if interval == 0 {
		interval = 1
	}

	counts := make([]float64, maxNum)
	labels := make([]string, maxNum)

	// count for every range
	for _, v := range data {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		idx := int((v - minVal) / interval)
		if idx >= maxNum {
			idx = maxNum - 1
		}
		counts[idx]++
	}

	// 生成标签
	for i := 0; i < maxNum; i++ {
		start := minVal + float64(i)*interval
		end := start + interval
		labels[i] = strconv.FormatFloat((start+end)/2, 'g', 3, 64)
	}

	barStat := Chart{
		TplData: BarStatChartData,
		Title:   title,
		Labels:  labels,
		Datasets: []*ChartDs{
			{
				Label:           "Count",
				Data:            counts,
				BackgroundColor: "rgba(54, 162, 235)",
			},
		},
	}

	return barStat.DumpFile(path)
}

type Chart struct {
	TplData   []byte     `json:"-"`
	Precision float64    `json:"-"`
	Title     string     `json:"title"`
	Labels    []string   `json:"labels"`
	Datasets  []*ChartDs `json:"datasets"`
}

type ChartDs struct {
	Label           string    `json:"label"`
	Data            []float64 `json:"data"`
	Color           string    `json:"color,omitempty"`
	BorderColor     string    `json:"borderColor,omitempty"`
	BackgroundColor string    `json:"backgroundColor,omitempty"`
	YAxisID         string    `json:"yAxisID,omitempty"`
	Hidden          bool      `json:"hidden"`
}
