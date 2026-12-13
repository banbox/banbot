package ledger

// ProtectionPlacement exposes a requested policy separately from its effective
// placement. An uncertain venue attempt is never reclassified as local fallback.
type ProtectionPlacement struct {
	Requested ProtectionMode
	Effective string
	Reason    string
	OrderID   string
}
