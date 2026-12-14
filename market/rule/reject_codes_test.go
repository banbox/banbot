package rule

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestRejectCodesAreUniqueSnakeCase(t *testing.T) {
	seen := map[string]bool{}
	snake := regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)
	for _, c := range RejectCodes() {
		if !snake.MatchString(c.Code) || seen[c.Code] || c.Layer == "" {
			t.Errorf("bad or duplicate code %+v", c)
		}
		seen[c.Code] = true
	}
	for r := Reason(1); r < reasonCount; r++ {
		if !seen[r.String()] {
			t.Errorf("rule reason %q is not in RejectCodes", r)
		}
	}
}

// TestReportsDocListsEveryRejectCode: the rejection table of the reports guide (both languages) lists exactly the
// codes of RejectCodes, so the documented keys of rejectCounts are the code's.
func TestReportsDocListsEveryRejectCode(t *testing.T) {
	var want []string
	for _, c := range RejectCodes() {
		want = append(want, c.Code)
	}
	slices.Sort(want)
	cell := regexp.MustCompile("`([a-z][a-z0-9_]*)`")
	for lang, heading := range map[string]string{"zh-CN": "## 拒单统计", "en-US": "## Rejection counts"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "bandoc", lang, "guide", "reports.md"))
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		i := strings.Index(text, heading)
		if i < 0 {
			t.Fatalf("%s: no %q section", lang, heading)
		}
		section := text[i+len(heading):]
		if j := strings.Index(section, "\n## "); j >= 0 {
			section = section[:j]
		}
		var got []string
		for _, line := range strings.Split(section, "\n") {
			if !strings.HasPrefix(line, "| `") {
				continue
			}
			first := strings.Split(line, "|")[1]
			for _, m := range cell.FindAllStringSubmatch(first, -1) {
				got = append(got, m[1])
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: documented codes %v, code %v", lang, got, want)
		}
	}
}
