package ui

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

// The frontend ships hand-written configuration examples (the "full config" drawer of the new backtest page and
// the factor workbench sample). They are documentation users copy, so each must load through the strict runtime
// configuration entry point: an unknown or removed key, a bad enum or a wrong type fails here instead of in a
// user's run.

var (
	templateLiteral = func(name string) *regexp.Regexp {
		return regexp.MustCompile("(?s)(?:const|export const) " + name + " = `(.*?)`;")
	}
	interpolation = regexp.MustCompile(`\$\{[^}]*\}`)
)

// frontendConfigExample extracts the template literal bound to name in a source file; the interpolated
// `${m.cfg_x()}` messages are replaced by a plain word (they only fill YAML comments).
func frontendConfigExample(t *testing.T, file, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.FromSlash(file))
	if err != nil {
		t.Fatal(err)
	}
	match := templateLiteral(name).FindSubmatch(raw)
	if match == nil {
		t.Fatalf("%s: no template literal %s", file, name)
	}
	text := interpolation.ReplaceAllString(string(match[1]), "comment")
	return strings.ReplaceAll(text, `\\n`, `\n`) // the source escapes a backslash in webhook content strings
}

// loadFrontendExample loads body as a layer over base (the run range and, for a fragment, the markets of the base
// configuration it is merged into). Warnings count as failures: the loader still accepts removed keys with a
// warning, which is exactly what a stale example must not rely on.
func loadFrontendExample(t *testing.T, base, body string) {
	t.Helper()
	dir := t.TempDir()
	write := func(name, text string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	paths := config.ArrString{write("base.yml", base), write("example.yml", body)}
	spec, err := config.LoadSpec(&config.LoadOptions{DataDir: dir, NoDefault: true, Configs: paths}, false)
	if err != nil {
		t.Fatalf("%s\n---\n%s", err.Short(), body)
	}
	if warnings := spec.Warnings(); len(warnings) > 0 {
		t.Fatalf("the example loads with warnings: %v\n---\n%s", warnings, body)
	}
}

func TestFrontendConfigExamplesLoad(t *testing.T) {
	const runRange = "time_start: '20240101'\ntime_end: '20240201'\n"
	for _, tc := range []struct{ name, file, literal, base string }{
		{"full config drawer", "src/lib/dev/AllConfig.svelte", "cfgYml", runRange},
		// the factor workbench replaces the run_policy of an existing configuration: markets come from the base
		{"factor workbench sample", "src/lib/factor/workbench.ts", "sampleConfig", runRange + "base_currency: USD\nmarkets: {crypto: {venue: binance, type: linear}}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loadFrontendExample(t, tc.base, frontendConfigExample(t, tc.file, tc.literal))
		})
	}
}
