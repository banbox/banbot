package config

import (
	"os"
	"strings"
	"testing"
)

// The complete examples at the end of doc/config.yml (between `# >>> example NAME` and `# <<< example`) are
// documentation users copy: each must load through the runtime entry point.
func TestDocConfigExamplesLoad(t *testing.T) {
	raw, err := os.ReadFile("../doc/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	examples := map[string]string{}
	var name string
	var body strings.Builder
	for _, line := range strings.Split(string(raw), "\n") {
		switch {
		case strings.HasPrefix(line, "# >>> example "):
			name = strings.TrimSpace(strings.TrimPrefix(line, "# >>> example "))
			body.Reset()
		case strings.HasPrefix(line, "# <<< example"):
			examples[name] = body.String()
			name = ""
		case name != "":
			body.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "#"), " "))
			body.WriteString("\n")
		}
	}
	for _, want := range []string{"crypto", "cn_stock", "us_stock", "mixed", "three_markets"} {
		if examples[want] == "" {
			t.Fatalf("example %q not found in doc/config.yml (found %d)", want, len(examples))
		}
	}
	for label, yml := range examples {
		t.Run(label, func(t *testing.T) {
			snap, loadErr := loadMarketsYAML(t, stripTimeRange(yml)) // the examples carry their own time range
			if loadErr != nil {
				t.Fatal(loadErr.Short())
			}
			if len(snap.View().Markets) == 0 {
				t.Fatal("no markets")
			}
		})
	}
}

// stripTimeRange removes the time range keys: loadMarketsYAML prepends its own.
func stripTimeRange(yml string) string {
	var out []string
	for _, line := range strings.Split(yml, "\n") {
		if strings.HasPrefix(line, "time_start:") || strings.HasPrefix(line, "time_end:") {
			continue
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}
