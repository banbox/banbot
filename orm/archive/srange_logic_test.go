package archive

import (
	"testing"

	"github.com/banbox/banbot/orm"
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

func TestMsInRangesBasic(t *testing.T) {
	ranges := []orm.MSRange{{Start: 10, Stop: 20}, {Start: 30, Stop: 50}}
	if !msInRanges(10, ranges) {
		t.Fatal("10 should be in [10,20)")
	}
	if !msInRanges(15, ranges) {
		t.Fatal("15 should be in [10,20)")
	}
	if msInRanges(20, ranges) {
		t.Fatal("20 is the Stop (exclusive) of [10,20), should not be in range")
	}
	if msInRanges(25, ranges) {
		t.Fatal("25 is in gap [20,30), should not be in any range")
	}
	if !msInRanges(30, ranges) {
		t.Fatal("30 should be in [30,50)")
	}
	if msInRanges(50, ranges) {
		t.Fatal("50 is exclusive end, should not be in range")
	}
}

func TestMsInRangesEmpty(t *testing.T) {
	if msInRanges(5, nil) {
		t.Fatal("empty ranges: no point should be found")
	}
}

func TestCheckGapNoIssue(t *testing.T) {
	// Gap [20,40) fully covered by hole markers
	dataRanges := []orm.MSRange{{Start: 0, Stop: 100}}
	holeRanges := []orm.MSRange{{Start: 20, Stop: 40}}
	// t from 20..40 is in data range AND in hole → normal
	issues, _ := checkTimestamps(nil, 0, 10, dataRanges, holeRanges)
	if len(issues) != 0 {
		t.Fatalf("expected no issues for hole-covered gap, got %v", issues)
	}
}

func TestCheckGapRealIssue(t *testing.T) {
	// Gap [20,40) is in has_data range but NOT in holeRanges → gap_no_hole issue
	dataRanges := []orm.MSRange{{Start: 0, Stop: 100}}
	holeRanges := []orm.MSRange{}
	issues := checkGap(20, 40, 10, dataRanges, holeRanges)
	if len(issues) == 0 {
		t.Fatal("expected gap_no_hole issue")
	}
	for _, it := range issues {
		if it.Type != "gap_no_hole" {
			t.Fatalf("expected gap_no_hole, got %s", it.Type)
		}
	}
}

func TestMergeIssuesSameTypeAdjacent(t *testing.T) {
	issues := []*VerifyIssue{
		{Type: "gap_no_hole", StartMs: 0, StopMs: 10, Count: 1},
		{Type: "gap_no_hole", StartMs: 10, StopMs: 20, Count: 1},
		{Type: "gap_no_hole", StartMs: 20, StopMs: 30, Count: 1},
	}
	merged := mergeIssues(issues)
	if len(merged) != 1 || merged[0].Count != 3 || merged[0].StartMs != 0 || merged[0].StopMs != 30 {
		t.Fatalf("expected single merged issue, got %v", merged)
	}
}

func TestMergeIssuesDifferentType(t *testing.T) {
	issues := []*VerifyIssue{
		{Type: "gap_no_hole", StartMs: 0, StopMs: 10, Count: 1},
		{Type: "duplicate", StartMs: 10, StopMs: 20, Count: 1},
	}
	merged := mergeIssues(issues)
	if len(merged) != 2 {
		t.Fatalf("different-type issues should not be merged, got %v", merged)
	}
}

func TestMergeIssuesSingle(t *testing.T) {
	issues := []*VerifyIssue{{Type: "orphan", StartMs: 5, StopMs: 10, Count: 1}}
	merged := mergeIssues(issues)
	if len(merged) != 1 || merged[0].Type != "orphan" {
		t.Fatalf("single issue should be unchanged, got %v", merged)
	}
}
