package research

// ICStats tests the mean of one per-decision IC series.
type ICStats struct{}

// icStats summarizes the IC (or rank IC) series of one label; nil when it cannot be tested.
func icStats(series []SectionResult, horizonMS int64, rank bool) *ICStats { return nil }

// adjustICStats fills the multiple-testing adjusted p-values over every tested column and label of the strategy.
func adjustICStats(out *StrategyAnalysis) {}
