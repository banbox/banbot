package kb

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/script"
)

func TestGetKB(t *testing.T) {
	for _, lang := range []string{LangCN, LangEN} {
		for _, name := range []string{"ts", "factor", "statarb"} {
			s, err := GetKB(lang, name)
			if err != nil || len(s) < 1000 {
				t.Fatalf("GetKB(%s,%s) err=%v len=%d", lang, name, err, len(s))
			}
		}
		all, err := GetKB(lang, "ts", "factor", "statarb")
		if err != nil || strings.Count(all, Separator) != 2 {
			t.Fatalf("multi GetKB(%s) err=%v", lang, err)
		}
	}
	if _, err := GetKB("fr", "ts"); err == nil {
		t.Fatal("expected lang error")
	}
	if _, err := GetKB("cn"); err == nil {
		t.Fatal("expected empty names error")
	}
	if _, err := GetKB("cn", "nope"); err == nil {
		t.Fatal("expected unknown name error")
	}
}

func TestScriptKBGeneratedFromSpecs(t *testing.T) {
	for _, lang := range []string{LangCN, LangEN} {
		doc, err := GetKB(lang, "script")
		if err != nil || strings.Contains(doc, scriptRefMarker) {
			t.Fatalf("script kb %s: err=%v marker left=%v", lang, err, strings.Contains(doc, scriptRefMarker))
		}
		for _, spec := range script.Specs() {
			if !strings.Contains(doc, "| `"+string(spec.Slot)+"` | `"+spec.Entry+"` |") || !strings.Contains(doc, spec.OutputDoc[:20]) {
				t.Errorf("%s: slot %s missing from the generated reference", lang, spec.Slot)
			}
		}
		// Every sample in the topic must compile, so documentation cannot rot.
		blocks := jsBlocks(doc)
		if len(blocks) < 5 {
			t.Fatalf("%s: expected at least 5 examples, got %d", lang, len(blocks))
		}
		for _, src := range blocks {
			if _, err := script.Compile("sample", src, ""); err != nil {
				t.Errorf("%s: sample does not compile: %v\n%s", lang, err, src)
			}
		}
	}
}

// jsBlocks returns fenced ```js blocks that start with a meta declaration.
func jsBlocks(doc string) []string {
	var out []string
	parts := strings.Split(doc, "```js\n")
	for _, p := range parts[1:] {
		body, _, ok := strings.Cut(p, "\n```")
		if ok && strings.Contains(body, "const meta") {
			out = append(out, body)
		}
	}
	return out
}
