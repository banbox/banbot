package finputs

import (
	"slices"

	fcore "github.com/banbox/banbot/factor/core"
	fstore "github.com/banbox/banbot/factor/store"
)

// MembershipFilter is a point-in-time eligibility rule over membership groups: an instrument passes at T when
// it is a member of Group (when set) and of none of Exclude at T.
type MembershipFilter struct {
	Group   string
	Exclude []string
}

func (f MembershipFilter) Enabled() bool { return f.Group != "" || len(f.Exclude) > 0 }

// Pass reports whether sid is eligible at tMS.
func (f MembershipFilter) Pass(src fcore.MembershipSource, sid int32, tMS int64) bool {
	if f.Group != "" && !src.Contains(f.Group, sid, tMS) {
		return false
	}
	for _, group := range f.Exclude {
		if src.Contains(group, sid, tMS) {
			return false
		}
	}
	return true
}

// Filter returns the eligible instruments of sids at tMS, in input order.
func (f MembershipFilter) Filter(src fcore.MembershipSource, sids []int32, tMS int64) []int32 {
	out := make([]int32, 0, len(sids))
	for _, sid := range sids {
		if f.Pass(src, sid, tMS) {
			out = append(out, sid)
		}
	}
	return out
}

// MembershipUniverse narrows a universe to the instruments eligible at tMS. Investable, Reference, Tradable and
// Evaluation keep only eligible instruments; an instrument that left stays in Tracked so its state and quotes
// continue. The version changes with the eligible set.
func MembershipUniverse(base fcore.Universe, src fcore.MembershipSource, filter MembershipFilter, tMS int64) fcore.Universe {
	if src == nil || !filter.Enabled() {
		return fcore.CloneUniverse(base)
	}
	out := fcore.Universe{Static: false}
	out.Investable = filter.Filter(src, fcore.SortedSIDs(base.Investable), tMS)
	out.Reference = filter.Filter(src, fcore.SortedSIDs(base.Reference), tMS)
	out.Tradable = filter.Filter(src, fcore.SortedSIDs(base.Tradable), tMS)
	out.Evaluation = filter.Filter(src, fcore.SortedSIDs(base.Evaluation), tMS)
	out.Tracked = fcore.SortedSIDs(append(append(slices.Clone(base.Tracked), base.Investable...), base.Reference...))
	out.Version = membershipVersion(base.Version, out.Investable, out.Reference)
	return out
}

func membershipVersion(base string, investable, reference []int32) string {
	hash, _ := fstore.ContentHash(struct{ Investable, Reference []int32 }{investable, reference})
	return base + "#members-" + hash[:12]
}
