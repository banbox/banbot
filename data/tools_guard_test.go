package data

import (
	"os"
	"path/filepath"
	"testing"

	tools "github.com/banbox/banbot/cli/tool/offline"
)

func TestIsRawContractEmptyName(t *testing.T) {
	if tools.IsRawContract("") {
		t.Fatal("empty name must not be a raw contract")
	}
}

func TestConvertFilesNonZipFileReturnsError(t *testing.T) {
	f := filepath.Join(t.TempDir(), "a.txt")
	if e := os.WriteFile(f, []byte("x"), 0o644); e != nil {
		t.Fatal(e)
	}
	err := tools.ConvertFiles(f, t.TempDir(), ".csv", 1, func(a, b string) string { return b }, nil)
	if err == nil {
		t.Fatal("expected error when input is not a zip file")
	}
}
