package ormtest

type RowScannerFunc func(dest ...any) error

func (f RowScannerFunc) Scan(dest ...any) error {
	return f(dest...)
}
