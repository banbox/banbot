package store

import (
	"unicode"

	"github.com/banbox/banbot/execution/ledger"
)

const MaxOCOGroupLen = 128

// validOCOGroup is the admission rule of an OCO group key: canonical (non-empty,
// no surrounding space), bounded and free of control characters.
func ValidOCOGroup(group string) bool {
	if !ledger.CanonicalID(group) || len(group) > MaxOCOGroupLen {
		return false
	}
	for _, r := range group {
		if unicode.IsControl(r) || r == unicode.ReplacementChar {
			return false
		}
	}
	return true
}
