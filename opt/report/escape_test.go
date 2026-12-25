package report_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/opt/tools"
)

// hostile are strings a strategy, a config or a venue could put into a report.
var hostile = []string{
	"</script><img src=x onerror=alert(1)>",
	"</SCRIPT ><svg/onload=alert(1)>",
	"<!--<script>",
	"--></style><iframe srcdoc=x>",
	`"};alert(1);var x={"`,
	"'+alert(1)+'",
	"${alert(1)}`",
	"line\u2028break\u2029end",
	`\</script>`,
	"a&lt;b & <b>c</b>",
	"javascript:alert(1)",
	"\r\n</script>\x00<script>alert(1)</script>",
}

// checkPage fails when a hostile string appears as markup, the page has another script element than its own two,
// or the policy does not allow exactly the inline script.
func checkPage(t *testing.T, page string) {
	t.Helper()
	lower := strings.ToLower(page)
	if n := strings.Count(lower, "</script"); n != 2 {
		t.Fatalf("%d </script in the page, want the template's 2", n)
	}
	if strings.Count(lower, "<script") != 2 || strings.Contains(lower, "<!--<script") {
		t.Fatal("a string added a <script")
	}
	for _, s := range hostile {
		if (strings.ContainsAny(s, "<>&\u2028\u2029") && strings.Contains(page, s)) || strings.Contains(page, "\u2028") || strings.Contains(page, "\u2029") {
			t.Fatalf("%q appears unescaped", s)
		}
	}
	const open = `<script type="text/javascript">`
	script := page[strings.Index(page, open)+len(open):]
	script = script[:strings.Index(script, "</script>")]
	sum := sha256.Sum256([]byte(strings.ReplaceAll(strings.ReplaceAll(script, "\r\n", "\n"), "\r", "\n")))
	want := "'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
	if !strings.Contains(page, `http-equiv="Content-Security-Policy"`) || !strings.Contains(page, want) {
		t.Fatalf("no policy allowing the inline script %s", want)
	}
	// the data is still the same strings to a JSON reader
	line := page[strings.Index(page, "var chartData = ")+len("var chartData = "):]
	line = line[:strings.Index(line, "\n")]
	var data struct {
		Datasets []struct{ Label string } `json:"datasets"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &data); err != nil {
		t.Fatalf("chart data no longer reads as JSON: %v", err)
	}
}

func hostilePage(s string) *report.Chart {
	return &report.Chart{Title: s, Labels: []string{s, "2026-01-02 00:00:00"},
		Datasets: []*report.ChartDs{{Label: "Real", Data: []float64{1, 2}, Color: s, BorderColor: s, BackgroundColor: s, YAxisID: s},
			{Label: s + ":" + s, Data: []float64{1, 2}}},
		Banner:     []report.BannerLine{{Severity: s, Text: s}},
		Texts:      &report.ChartTexts{ToggleAll: s, XAxis: s, YAxis: s, YRight: s},
		LabelNames: report.LabelNames{s + ":" + s: s}}
}

func TestReportPagesEscapeHostileStrings(t *testing.T) {
	for _, s := range hostile {
		out, err := hostilePage(s).Dump()
		if err != nil {
			t.Fatal(err)
		}
		checkPage(t, string(out))
		if bare := report.WithoutPolicy(string(out)); strings.Contains(bare, "Content-Security-Policy") || !strings.Contains(bare, `<meta charset="UTF-8">`) {
			t.Fatal("the policy was not removed cleanly")
		}
	}
}

// The merged comparison page takes its strings from older pages and the caller's names.
func TestMergedPageEscapesHostileStrings(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{}
	for i, s := range hostile[:2] {
		page := &report.Chart{Title: s, Labels: []string{"2026-01-01 00:00:00", "2026-01-02 00:00:00"},
			Datasets: []*report.ChartDs{{Label: "Real", Data: []float64{1, 2}}}}
		path := filepath.Join(dir, string(rune('a'+i))+".html")
		if err := page.DumpFile(path); err != nil {
			t.Fatal(err)
		}
		files[path] = s
	}
	out := filepath.Join(dir, "merged.html")
	if err := tools.MergeAssetsHtml(out, files, []string{"Real"}, false); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	checkPage(t, string(data))
}
