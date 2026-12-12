package dev

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/opt"
)

func TestLoadTaskCardPrefersCardAndCachesLegacyAssets(t *testing.T) {
	dir := t.TempDir()
	html := "<script>\nvar chartData = {\"labels\":[],\"datasets\":[{\"label\":\"Real\",\"data\":[1,2,3]},{\"label\":\"Available\",\"data\":[4,5,6]}]}\n</script>"
	if err := os.WriteFile(filepath.Join(dir, "assets.html"), []byte(html), 0o644); err != nil {
		t.Fatal(err)
	}
	reals, used := loadTaskCard([]string{dir})
	if len(reals) != 3 || len(used) != 3 {
		t.Fatalf("legacy parse = %v %v", reals, used)
	}
	if _, err := opt.ReadCard(dir); err != nil {
		t.Fatalf("legacy parse must be cached as card.json: %v", err)
	}
	// Once cached the HTML is not needed (reports pruned of assets.html keep their card).
	if err := os.Remove(filepath.Join(dir, "assets.html")); err != nil {
		t.Fatal(err)
	}
	reals, _ = loadTaskCard([]string{dir})
	if len(reals) != 3 || reals[2] != 3 {
		t.Fatalf("card read = %v", reals)
	}
	if r, u := loadTaskCard([]string{t.TempDir()}); r != nil || u != nil {
		t.Fatal("report without chart must yield no card")
	}
	if !strings.HasSuffix(opt.CardFile, ".json") {
		t.Fatal("card file name")
	}
}
