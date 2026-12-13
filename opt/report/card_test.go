package report

import (
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestCardRoundTripDownsamplesAndDropsNonFinite(t *testing.T) {
	dir := t.TempDir()
	real := make([]float64, 1000)
	for i := range real {
		real[i] = float64(i)
	}
	real[10] = math.NaN()
	if err := WriteCard(dir, NewCard(real, nil)); err != nil {
		t.Fatal(err)
	}
	card, err := ReadCard(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(card.Reals) > CardPoints || len(card.Reals) < CardPoints-1 || card.Reals[0] != 0 || card.Reals[len(card.Reals)-1] != 999 || len(card.Used) != 0 {
		t.Fatalf("card = %d points first=%v last=%v used=%d", len(card.Reals), card.Reals[0], card.Reals[len(card.Reals)-1], len(card.Used))
	}
	if _, err := os.Stat(filepath.Join(dir, CardFile+".tmp")); !os.IsNotExist(err) {
		t.Fatalf("temp file left behind: %v", err)
	}
	empty := t.TempDir()
	if err := WriteCard(empty, Card{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(empty, CardFile)); !os.IsNotExist(err) {
		t.Fatal("an empty curve must not produce a card")
	}
}
