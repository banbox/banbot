package profile

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/market/rule"
)

// repoRoot is the module root, two levels above market/rule.
const repoRoot = "../../.."

// TestEveryProfileDeclaresCapabilities makes a new market declare what it supports and name the tests that
// exercise it: a profile without a declaration, or with evidence that is not a test of the repository, fails.
func TestEveryProfileDeclaresCapabilities(t *testing.T) {
	r, err := NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	names := r.Profiles()
	if len(names) == 0 {
		t.Fatal("no embedded profiles")
	}
	for _, name := range names {
		info, _ := r.Profile(name)
		c := info.Capabilities
		if c == nil {
			t.Errorf("profile %s declares no capabilities block", name)
			continue
		}
		for _, ev := range slices.Concat(c.Evidence.E2E, c.Evidence.Rules, c.Evidence.Paper) {
			if !testExists(t, ev) {
				t.Errorf("profile %s: evidence %q is not a test of the repository (want <dir>:<TestName>)", name, ev)
			}
		}
		if len(c.Evidence.E2E) == 0 && c.Maturity() == rule.MaturityVerified {
			t.Errorf("profile %s: maturity verified without end-to-end evidence", name)
		}
	}
}

func TestMaturityIsDerivedFromEvidence(t *testing.T) {
	for _, tc := range []struct {
		c    *rule.Capabilities
		want string
	}{
		{nil, rule.MaturityDeclared},
		{&rule.Capabilities{}, rule.MaturityDeclared},
		{&rule.Capabilities{Evidence: rule.Evidence{Rules: []string{"a:TestA"}}}, rule.MaturityRulesVerified},
		{&rule.Capabilities{Evidence: rule.Evidence{E2E: []string{"a:TestA"}}}, rule.MaturityVerified},
	} {
		if got := tc.c.Maturity(); got != tc.want {
			t.Errorf("%+v: maturity %s, want %s", tc.c, got, tc.want)
		}
	}
}

func testExists(t *testing.T, ev string) bool {
	t.Helper()
	dir, name, ok := strings.Cut(ev, ":")
	if !ok || dir == "" || !strings.HasPrefix(name, "Test") {
		return false
	}
	files, _ := filepath.Glob(filepath.Join(repoRoot, filepath.FromSlash(dir), "*_test.go"))
	decl := regexp.MustCompile(`(?m)^func ` + regexp.QuoteMeta(name) + `\(`)
	for _, f := range files {
		if data, err := os.ReadFile(f); err == nil && decl.Match(data) {
			return true
		}
	}
	return false
}

// docLabels are the cell words of the capability table of each bandoc language.
var docLabels = map[string]struct{ yes, no string }{"zh-CN": {"是", "否"}, "en-US": {"yes", "no"}}

// TestDocsCapabilityTableMatchesDeclarations keeps the capability table of the bandoc multi-market page (both
// languages) equal to the declarations in the profiles: one row per embedded profile, no other.
func TestDocsCapabilityTableMatchesDeclarations(t *testing.T) {
	r, err := NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	for lang, lbl := range docLabels {
		data, err := os.ReadFile(filepath.Join(repoRoot, "bandoc", lang, "guide", "multi_market.md"))
		if err != nil {
			t.Fatal(err)
		}
		rows := map[string]string{}
		row := regexp.MustCompile("(?m)^\\| `(\\w+)` \\| ([^|\\n]+\\| [^|\\n]+\\| [^|\\n]+\\| [^|\\n]+\\| [^|\\n]+\\| [^|\\n]+)\\|$")
		for _, m := range row.FindAllStringSubmatch(string(data), -1) {
			if _, ok := r.Profile(m[1]); ok {
				rows[m[1]] = strings.Join(strings.Fields(strings.ReplaceAll(m[2], "|", " | ")), " ")
			}
		}
		yn := func(b bool) string {
			if b {
				return lbl.yes
			}
			return lbl.no
		}
		for _, name := range r.Profiles() {
			info, _ := r.Profile(name)
			c := info.Capabilities
			want := strings.Join([]string{info.Timezone, "`" + c.Maturity() + "`", yn(c.AdjFactors), yn(c.Continuous), yn(c.Options), yn(c.Fundamentals)}, " | ")
			if got := rows[name]; got != want {
				t.Errorf("%s: bandoc row of %s is %q, the declaration says %q", lang, name, got, want)
			}
		}
		if len(rows) != len(r.Profiles()) {
			t.Errorf("%s: %d capability rows in the page, %d profiles", lang, len(rows), len(r.Profiles()))
		}
	}
}
