package expr

import (
	"os"
	"regexp"
	"strings"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

// Every function the registry declares must be documented, and every documented ts.* indicator must exist.
func TestDocumentationCoversRegistry(t *testing.T) {
	var docs strings.Builder
	for _, name := range []string{"../../doc/factor_indicators.md", "../../doc/factor_expression_guide.md"} {
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		docs.Write(raw)
	}
	text := docs.String()
	for _, name := range fcore.ExprNames() {
		leaf := name[strings.LastIndex(name, ".")+1:]
		if ok, _ := regexp.MatchString(`\b`+regexp.QuoteMeta(leaf)+`\b`, text); !ok {
			t.Errorf("function %s is registered but not documented", name)
		}
	}
	known := map[string]bool{}
	for _, name := range fcore.ExprNames() {
		known[name] = true
	}
	for _, m := range regexp.MustCompile("`ts\\.([a-z0-9_]+)").FindAllStringSubmatch(text, -1) {
		if !known["ts."+m[1]] {
			t.Errorf("documented function ts.%s is not registered", m[1])
		}
	}
}

func TestCatalogGeneratedFromRegistry(t *testing.T) {
	catalog := Catalog()
	seen := map[string]fcore.ExprHelp{}
	for _, h := range catalog {
		seen[h.Name] = h
	}
	for _, want := range []string{"ts.sma", "ts.macd", "cs.rank", "clip", "ts.lag", "field", "mtf.asof"} {
		h, ok := seen[want]
		if !ok || h.Signature == "" || h.Doc == "" {
			t.Errorf("catalog entry %s incomplete: %+v", want, h)
		}
	}
	if h := seen["ts.wma"]; len(h.Aliases) != 1 || h.Aliases[0] != "ts.decay_linear" {
		t.Errorf("wma aliases: %+v", h.Aliases)
	}
	if !strings.Contains(HelpMarkdown(), "`ts.atr([high, low, close,] period)`") {
		t.Errorf("help markdown missing generated signature:\n%s", HelpMarkdown())
	}
}
