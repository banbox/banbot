package ormtest

type BudgetTrackingRows struct {
	*InterfaceRows
	Closed  bool
	Scanned int
}

func (r *BudgetTrackingRows) Close() { r.Closed = true }

func (r *BudgetTrackingRows) Scan(dest ...any) error {
	r.Scanned++
	return r.InterfaceRows.Scan(dest...)
}
