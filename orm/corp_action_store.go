package orm

import (
	"errors"
	"fmt"
	"math"
)

// CorpActionKey identifies a corporate action of an instrument.
type CorpActionKey struct {
	ExMS int64
	Type string
}

// Key returns the logical key of the action inside its instrument.
func (a *CorpAction) Key() CorpActionKey {
	return CorpActionKey{ExMS: a.ExMS, Type: a.Type}
}

// sameFacts reports whether two actions of one key carry the same stored facts.
func (a *CorpAction) SameFacts(b *CorpAction) bool {
	return a.Ratio == b.Ratio && a.Cash == b.Cash && a.Currency == b.Currency && a.PayMS == b.PayMS
}

func (a *CorpAction) Validate() error {
	if a == nil {
		return errors.New("corporate action is nil")
	}
	if a.Sid <= 0 || a.ExMS <= 0 {
		return fmt.Errorf("corporate action needs a sid and an ex time: sid=%d ex_ms=%d", a.Sid, a.ExMS)
	}
	switch a.Type {
	case CorpDividend:
		if !(a.Cash > 0) || math.IsInf(a.Cash, 0) {
			return fmt.Errorf("dividend of sid %d at %d needs a positive cash amount, got %v", a.Sid, a.ExMS, a.Cash)
		}
	case CorpSplit:
		if !(a.Ratio > 0) || math.IsInf(a.Ratio, 0) {
			return fmt.Errorf("split of sid %d at %d needs a positive ratio, got %v", a.Sid, a.ExMS, a.Ratio)
		}
	case CorpRights:
		if !(a.Ratio > 0) || math.IsInf(a.Ratio, 0) || !(a.Cash >= 0) || math.IsInf(a.Cash, 0) {
			return fmt.Errorf("rights issue of sid %d at %d needs a positive ratio and a price, got ratio=%v cash=%v",
				a.Sid, a.ExMS, a.Ratio, a.Cash)
		}
	default:
		return fmt.Errorf("unknown corporate action type %q of sid %d at %d", a.Type, a.Sid, a.ExMS)
	}
	return nil
}
