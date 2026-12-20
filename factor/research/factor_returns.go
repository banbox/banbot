package research

import fcore "github.com/banbox/banbot/factor/core"

// FactorReturnSection is one decision's multivariate cross-sectional regression of a label on the factor columns.
type FactorReturnSection struct{}

// FactorReturnAnalysis is the time series of factor returns of one label.
type FactorReturnAnalysis struct{}

func factorReturnSections(names []string, columns map[string]map[int32]fcore.Numeric, sids []int32, byLabel map[string]map[int32]fcore.Numeric) []FactorReturnSection {
	return nil
}

func buildFactorReturns(reports []Report, horizons map[string]int64) []FactorReturnAnalysis {
	return []FactorReturnAnalysis{}
}
