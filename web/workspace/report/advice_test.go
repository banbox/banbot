package report

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/opt"
)

func TestLoadAdviceReport(t *testing.T) {
	dir := t.TempDir()
	if LoadAdviceReport(dir) != nil {
		t.Fatal("a report without advice.json has none")
	}
	path := filepath.Join(dir, opt.AdviceFile)
	for content, want := range map[string]bool{`{"mode":"replay"}`: true, `{}`: false, `not json`: false} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := LoadAdviceReport(dir) != nil; got != want {
			t.Errorf("%s: loaded %v, want %v", content, got, want)
		}
	}
}
