package tool

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

var bindDocBlock = regexp.MustCompile("(?s)```yaml\n(# bind-example: [a-z-]+\n.*?)```")
var bindDocEnv = regexp.MustCompile(`\$\{([A-Z_]+)\}`)

// The minimal account/venue examples of the user documentation (multi_market.md, both languages) are marked
// `# bind-example: <name>`: each must pass `validate-config --for live` as written (only the database section and the
// execution declaration that every live run needs are added), and both languages carry the same set.
func TestDocBindExamplesPassLiveValidation(t *testing.T) {
	want := []string{"multi-venue-dry-run", "multi-venue-prod", "same-venue-spot-futures", "single-venue"}
	for _, lang := range []string{"zh-CN", "en-US"} {
		raw, err := os.ReadFile("../../bandoc/" + lang + "/guide/multi_market.md")
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, match := range bindDocBlock.FindAllStringSubmatch(string(raw), -1) {
			block := match[1]
			name := strings.TrimSpace(strings.TrimPrefix(strings.SplitN(block, "\n", 2)[0], "# bind-example:"))
			names = append(names, name)
			for _, env := range bindDocEnv.FindAllStringSubmatch(block, -1) {
				t.Setenv(env[1], "value-of-"+env[1])
			}
			doc := liveHeader + block
			if !strings.Contains(doc, "\nexecution:") {
				doc += "execution: {funding_policy: explicit-zero}\n"
			}
			res := ValidateConfigFor(&config.LoadOptions{ConfigData: doc, NoDefault: true, Env: config.EnvExpandAll()}, ValidateForLive, true)
			if !res.OK || len(res.Problems) != 0 {
				t.Errorf("%s %s: %+v", lang, name, res.Problems)
			}
		}
		if got := strings.Join(slices.Sorted(slices.Values(names)), ","); got != strings.Join(want, ",") {
			t.Errorf("%s examples = %s, want %s", lang, got, strings.Join(want, ","))
		}
	}
}
