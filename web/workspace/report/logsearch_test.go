package report

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSearchLogPagesBackwards(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.log")
	var text strings.Builder
	for i := 0; i < 200; i++ {
		text.WriteString("line needle ")
		text.WriteString(strings.Repeat("x", 20))
		if i%2 == 1 {
			text.WriteString(" odd")
		}
		text.WriteString("\n")
	}
	if err := os.WriteFile(path, []byte(text.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	lines, next, err := SearchLog(file, "odd", 0, 1024)
	if err != nil || len(lines) == 0 || next <= 0 {
		t.Fatalf("lines=%d next=%d err=%v", len(lines), next, err)
	}
	for _, line := range lines {
		if !strings.HasSuffix(line, " odd") {
			t.Fatalf("unmatched line %q", line)
		}
	}
	older, _, err := SearchLog(file, "odd", next, 1024)
	if err != nil || len(older) == 0 {
		t.Fatalf("older=%d err=%v", len(older), err)
	}
	if _, _, err := SearchLog(file, "odd", -1, 1024); err == nil {
		t.Fatal("negative cursor accepted")
	}
}
