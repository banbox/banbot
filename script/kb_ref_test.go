package script

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/kb"
)

func TestScriptKBGeneratedFromSpecs(t *testing.T) {
	for _, lang := range []string{kb.LangCN, kb.LangEN} {
		doc, err := kb.GetKB(lang, "script")
		if err != nil || strings.Contains(doc, "<!-- script-api-ref -->") {
			t.Fatalf("script kb %s: err=%v marker left=%v", lang, err, strings.Contains(doc, "<!-- script-api-ref -->"))
		}
		for _, spec := range Specs() {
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
			if _, err := Compile("sample", src, ""); err != nil {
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
