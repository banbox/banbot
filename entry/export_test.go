package entry

// NewOldContractUnitsError exposes the refusal for TestEveryErrorDeclaresItsStartReason.
func NewOldContractUnitsError() error { return &oldContractUnitsError{instrument: "x"} }
