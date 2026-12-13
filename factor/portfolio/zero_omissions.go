package fportfolio

import (
	"slices"
)

// FullZeroOmissions names synthetic zero declarations that need no new quote
// after their SID leaves execution membership. Explicit targets are retained;
// consumers must still verify flat settled owner evidence before omitting them.
func FullZeroOmissions(target, previous *PortfolioTarget, declaredSIDs []int32) map[int32]bool {
	result := map[int32]bool{}
	if target == nil || previous == nil || target.Spec().Mode != Full {
		return result
	}
	explicit := target.Allocations()
	for sid, a := range previous.Allocations() {
		if _, supplied := explicit[sid]; !supplied && a.Value == "0" && !slices.Contains(declaredSIDs, sid) {
			result[sid] = true
		}
	}
	return result
}
