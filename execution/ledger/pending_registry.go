package ledger

// PendingDefinition contains everything the account needs to advance a lot
// without a strategy facade or its presentation metadata.
type PendingDefinition struct {
	Order           PendingOrder
	Instrument      Instrument
	Specs           []PositionProtection
	Policy          OrderPolicy
	CommandRevision int64 `json:",omitempty"`
}
