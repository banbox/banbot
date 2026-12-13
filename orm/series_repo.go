package orm

type RowScanner interface {
	Scan(dest ...any) error
}

func NormalizedSeriesBinding(binding SeriesBinding) SeriesBinding {
	if binding.SIDColumn == "" {
		binding.SIDColumn = "sid"
	}
	return binding
}
