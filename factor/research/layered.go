package research

import fcore "github.com/banbox/banbot/factor/core"

// LayerSection is the rebalance of the quantile portfolios at one evaluated decision.
type LayerSection struct{}

// LayerBook holds the quantile portfolios of every column and label between evaluations.
type LayerBook struct{}

func NewLayerBook() *LayerBook { return &LayerBook{} }

// section advances the portfolios of one column and label; a nil book returns nil.
func (b *LayerBook) section(column, label string, ordered []pair, returns map[int32]fcore.Numeric, spec EvaluationSpec) *LayerSection {
	return nil
}

// LayeredBacktest is the net-value backtest of the quantile portfolios of one label.
type LayeredBacktest struct{}

func buildLayers(reports []Report, column, label string) *LayeredBacktest { return nil }
