package research

import fcore "github.com/banbox/banbot/factor/core"

// GroupMetrics is the cross-sectional result inside one instrument group.
type GroupMetrics struct{}

// GroupAnalysis aggregates GroupMetrics of one group over the decisions.
type GroupAnalysis struct{}

func groupMetrics(sids []int32, values, returns map[int32]fcore.Numeric, groups map[int32]string) []GroupMetrics {
	return nil
}

func buildGroups(reports []Report, column, label string) []GroupAnalysis { return []GroupAnalysis{} }
