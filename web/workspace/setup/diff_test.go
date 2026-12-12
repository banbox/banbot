package setup

import (
	"strings"
	"testing"
)

func TestLineDiff(t *testing.T) {
	diff, changed := LineDiff("a\nb\nc", "a\nx\nc", 10)
	if !changed || diff != "+ x\n- b" && diff != "- b\n+ x" {
		t.Fatalf("diff = %q", diff)
	}
	if diff, changed := LineDiff("same", "same", 10); changed || diff != "" {
		t.Fatalf("unchanged = %q %v", diff, changed)
	}
	long := strings.Repeat("l\n", 50)
	diff, _ = LineDiff("", long, 5)
	if !strings.Contains(diff, "more changed lines") {
		t.Fatalf("truncation missing: %q", diff)
	}
}
