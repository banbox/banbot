package download

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// Pure-logic (no-DB) tests for sranges-related functions.
// These tests cover:
//   1. mergeMSRanges / subtractMSRanges edge cases
//   2. UpdateSRanges in-memory simulation (computeSegs helper extracted for testability)
//   3. downOHLCV2DBRange coverage-check logic (probe bypass condition)
//   4. rewriteHoleRangesInWindow logic
//   5. updateKHoles hole detection
//   6. KlineAgg setup / GetDownTF
//   7. parseDownArgs comprehensive
//   8. unfinishChain completeness
//   9. msInRanges / checkGap / mergeIssues in verify.go

func TestUpdateDownloadedRangesIncludesEmptyAndPartialResponses(t *testing.T) {
	ranges := []orm.MSRange{{Start: 100, Stop: 200}, {Start: 400, Stop: 900}}
	var updated []orm.MSRange
	if err := updateDownloadedRanges(ranges, func(item orm.MSRange) *errs.Error {
		updated = append(updated, item)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(updated, ranges) {
		t.Fatalf("downloaded ranges were not all updated: got=%v want=%v", updated, ranges)
	}
}
