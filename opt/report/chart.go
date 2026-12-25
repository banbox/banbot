package report

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"math"
	"os"
	"regexp"
	"strings"

	utils2 "github.com/banbox/banexg/utils"

	"github.com/banbox/banexg/errs"
)

//go:embed lines.html
var LineChartData []byte

/*
DumpChart dump a chart html with datasets. draw line chart if tplData is nil
*/
func DumpChart(path, title string, label []string, prec float64, tplData []byte, items []*ChartDs, banner ...BannerLine) *errs.Error {
	g := Chart{
		Banner:    banner,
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
	// The data sits inside a <script> element: <, >, &, U+2028 and U+2029 are written as JSON escapes, so no
	// string of it can end the element or the statement.
	var safe bytes.Buffer
	json.HTMLEscape(&safe, data)
	builtin := bytes.Equal(g.TplData, LineChartData)
	content = strings.Replace(content, "{'inject': 1}", safe.String(), 1)
	if builtin {
		content = withPolicy(content)
	}
	return []byte(content), nil
}

// chartLibrary is the only external script of the built-in page.
const chartLibrary = "https://cdn.jsdelivr.net/npm/chart.js"

// withPolicy adds a Content-Security-Policy to the built-in page: only the chart library and the page's own inline
// script (by hash) run, and nothing else is loaded or submitted. A user's own template (lines.html in the data
// directory) is left as written: its scripts are not known here.
func withPolicy(page string) string {
	const open = `<script type="text/javascript">`
	start := strings.Index(page, open)
	if start < 0 {
		return page
	}
	start += len(open)
	end := strings.Index(page[start:], "</script>")
	if end < 0 {
		return page
	}
	// browsers hash the script text after turning CR and CRLF into LF
	text := strings.ReplaceAll(strings.ReplaceAll(page[start:start+end], "\r\n", "\n"), "\r", "\n")
	sum := sha256.Sum256([]byte(text))
	policy := "default-src 'none'; script-src " + chartLibrary + " 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) +
		"'; style-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'"
	const charset = `<meta charset="UTF-8">`
	return strings.Replace(page, charset, charset+"\n    <meta http-equiv=\"Content-Security-Policy\" content=\""+policy+"\">", 1)
}

// WithoutPolicy is a report page without the policy of the built-in template, for a host that serves the page with
// its own Content-Security-Policy response header and adds scripts or moves the chart library: a policy in the
// document cannot be relaxed by a header.
func WithoutPolicy(page string) string { return policyMeta.ReplaceAllString(page, "") }

var policyMeta = regexp.MustCompile(`[ \t]*<meta http-equiv="Content-Security-Policy" content="[^"]*">\r?\n?`)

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

type Chart struct {
	TplData   []byte     `json:"-"`
	Precision float64    `json:"-"`
	Title     string     `json:"title"`
	Labels    []string   `json:"labels"`
	Datasets  []*ChartDs `json:"datasets"`
	// Banner lines are shown on top of the page (possible backtest distortion), most severe first.
	Banner []BannerLine `json:"banner,omitempty"`
	// Texts are the fixed strings of the page; an empty one keeps the template's own (English button, no axis title).
	Texts *ChartTexts `json:"texts,omitempty"`
	// LabelNames maps a dataset label to the name the legend shows. Datasets keep their own label in the embedded
	// data, which other readers parse.
	LabelNames LabelNames `json:"labelNames,omitempty"`
}

// LabelNames is written with sorted keys, so a report does not differ from run to run.
type LabelNames map[string]string

// MarshalJSON implements json.Marshaler.
func (n LabelNames) MarshalJSON() ([]byte, error) { return json.Marshal(map[string]string(n)) }

// ChartTexts are the localisable strings of a chart page.
type ChartTexts struct {
	ToggleAll string `json:"toggleAll,omitempty"`
	XAxis     string `json:"xAxis,omitempty"`
	YAxis     string `json:"yAxis,omitempty"`
	YRight    string `json:"yRight,omitempty"`
}

// BannerLine is one warning line of a chart page; Severity is high, medium or low.
type BannerLine struct {
	Severity string `json:"severity"`
	Text     string `json:"text"`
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
