package research

import (
	"math"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

func TestOrderedValidTiesAndInvalid(t *testing.T) {
	v := map[int32]fcore.Numeric{
		5: {Value: 1, Validity: fcore.Valid}, 2: {Value: 1, Validity: fcore.Valid}, 7: {Value: -3, Validity: fcore.Valid},
		9: {Value: math.NaN(), Validity: fcore.Missing}, 4: {Value: math.Inf(1), Validity: fcore.Valid},
	}
	got := OrderedValid(v)
	want := []int32{7, 2, 5} // -3, then the tie 1 by sid; the NaN and Inf are not valid
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v want %v", got, want)
		}
	}
}

func TestQuantileBucketIsTheEvaluationRule(t *testing.T) {
	// 9 values in 5 buckets: i*5/9 = 0,0,1,1,2,2,3,3,4
	want := []int{0, 0, 1, 1, 2, 2, 3, 3, 4}
	for i, w := range want {
		if got := QuantileBucket(i, 9, 5); got != w {
			t.Fatalf("i=%d got %d want %d", i, got, w)
		}
	}
}
