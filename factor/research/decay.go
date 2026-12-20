package research

import fcore "github.com/banbox/banbot/factor/core"

// LaggedColumns are the factor columns frozen Lag decisions before the evaluated one.
type LaggedColumns struct {
	Lag     int
	Columns map[string]map[int32]fcore.Numeric
}

// LagIC is the IC of the factor value Lag decisions old against the current label.
type LagIC struct {
	Lag, Pairs int
	IC, RankIC fcore.Numeric
}

// LagValue is a per-lag statistic.
type LagValue struct {
	Lag   int
	Value fcore.Numeric
}

// DecayAnalysis describes how fast the factor loses its predictive power.
type DecayAnalysis struct{}

func lagICs(column string, sids []int32, returns map[int32]fcore.Numeric, lagged []LaggedColumns) []LagIC {
	return nil
}

func lagAutocorrelations(column string, sids []int32, values map[int32]fcore.Numeric, lagged []LaggedColumns) []LagValue {
	return nil
}

// buildDecay summarizes one column; groups are the reports per decision time.
func buildDecay(col ColumnAnalysis, groups [][]Report) *DecayAnalysis { return nil }
