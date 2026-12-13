package orm

// SymbolSource is the runtime instrument master a query handle resolves sids from; *Catalog implements it.
type SymbolSource interface {
	BySID(sid int32) *Instrument
}
