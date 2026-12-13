package download

import (
	"reflect"
	"testing"

	"github.com/banbox/banexg"
)

func TestVendorBase(t *testing.T) {
	vendor := []*banexg.AdjFactor{{Time: 10, Factor: 2}, {Time: 20, Factor: 3}, {Time: 30, Factor: 4}}
	cases := []struct {
		name         string
		lastStart    int64
		lastFactor   float64
		firstIsEvent bool
		want         float64
	}{
		{"venue level in effect at the stored point", 25, 1.5, false, 3 / 1.5},
		{"stored point exactly on a venue time", 20, 3, false, 1},
		{"nothing in effect, the first value is the level the series starts at", 5, 1, false, 2},
		{"nothing in effect, the first value is an ex-date change from 1", 5, 2, true, 0.5},
	}
	for _, c := range cases {
		if got := vendorBase(vendor, c.lastStart, c.lastFactor, c.firstIsEvent); got != c.want {
			t.Fatalf("%s: base = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestVendorPriceChanges(t *testing.T) {
	vendor := []*banexg.AdjFactor{{Time: 10, Factor: 2}, {Time: 20, Factor: 2}, {Time: 30, Factor: 4}, {Time: 40, Factor: 4}, {Time: 50, Factor: 8}}
	// stored line is at factor 1 from time 15 on; venue level 2 corresponds to it (base 2)
	priceAt, times := vendorPriceChanges(vendor, 15, 1, 2)
	if !reflect.DeepEqual(times, []int64{30, 50}) {
		t.Fatalf("change times = %v, want [30 50]", times)
	}
	if priceAt[30] != 2 || priceAt[50] != 4 || len(priceAt) != 2 {
		t.Fatalf("priceAt = %v", priceAt)
	}
	// nothing newer than the stored point: no change
	if p, ts := vendorPriceChanges(vendor, 50, 4, 2); len(p) != 0 || len(ts) != 0 {
		t.Fatalf("no new venue data: %v %v", p, ts)
	}
}
