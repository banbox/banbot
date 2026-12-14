package rule

// Hooks for the external tests (package rule_test), which load profiles through market/rule/profile.

// Equal exposes Spec.equal.
func (s *Spec) Equal(o *Spec) bool { return s.equal(o) }

// ReasonCount is the number of Reason values.
const ReasonCount = reasonCount
