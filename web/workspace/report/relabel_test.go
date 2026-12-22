package report

import (
	"testing"
	"time"
)

func TestRelabelTimesConvertsOnlyDateLabels(t *testing.T) {
	zone := time.FixedZone("UTC+8", 8*3600)
	page := []byte(`var chartData = {"title":"t","labels":["2026-01-01 23:00:00","other"],"datasets":[]}`)
	want := `var chartData = {"title":"t","labels":["2026-01-02 07:00:00","other"],"datasets":[]}`
	if got := string(RelabelTimes(page, time.UTC, zone)); got != want {
		t.Fatalf("got %s", got)
	}
	for _, plain := range []string{"<html></html>", `{"labels":3}`} {
		if got := string(RelabelTimes([]byte(plain), time.UTC, zone)); got != plain {
			t.Fatalf("changed %s", got)
		}
	}
}
