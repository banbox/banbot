package afml

import (
	"reflect"
	"testing"

	stat "github.com/banbox/banbot/factor/stat"
)

func TestAFMLPurgedFoldsAndCPCVPaths(t *testing.T) {
	spans := make([]stat.EventSpan, 12)
	for i := range spans {
		spans[i] = stat.EventSpan{Start: i * 3, End: i*3 + 3}
	}
	folds, err := PurgedKFold(spans, 3, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range folds {
		for _, i := range s.Train {
			for _, j := range s.Test {
				a, b := spans[i], spans[j]
				if a.Start <= b.End && a.End >= b.Start {
					t.Fatalf("overlap train=%d test=%d", i, j)
				}
			}
		}
	}
	if !reflect.DeepEqual(folds[0].Train, []int{5, 6, 7, 8, 9, 10, 11}) {
		t.Fatal(folds[0])
	}
	plan, err := CombinatorialPurgedCV(spans, 6, 2, 1, 15)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Splits) != 15 || len(plan.Paths) != 5 {
		t.Fatalf("%d splits %d paths", len(plan.Splits), len(plan.Paths))
	}
	for g := 0; g < 6; g++ {
		seen := map[int]bool{}
		for _, path := range plan.Paths {
			split := path[g]
			if seen[split] {
				t.Fatal("test occurrence reused")
			}
			seen[split] = true
			found := false
			for _, tg := range plan.Splits[split].TestGroups {
				found = found || tg == g
			}
			if !found {
				t.Fatal("path references wrong group")
			}
		}
	}
	if _, err = CombinatorialPurgedCV(spans, 6, 2, 0, 14); err == nil {
		t.Fatal("split budget ignored")
	}
	remainder := append(spans, stat.EventSpan{Start: 36, End: 37})
	p, _ := CombinatorialPurgedCV(remainder, 6, 1, 0, 6)
	if len(p.Groups[5]) != 3 {
		t.Fatal(p.Groups)
	}
}
