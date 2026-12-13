package fcore

import (
	"strings"

	"github.com/banbox/banbot/data/sector"
	"github.com/banbox/banbot/orm/refdata"
)

const opMember = "member"

// MembershipSource answers as-of group membership: intervals are [start, end), so an instrument added at T is
// a member from T on and one removed at T is not a member at T. *refdata.MembershipIndex implements it.
type MembershipSource interface {
	Contains(group string, sid int32, tMS int64) bool
	GroupCode(prefix string, sid int32, tMS int64) (string, bool)
	MembersAt(group string, tMS int64) []int32
}

var _ MembershipSource = (*refdata.MembershipIndex)(nil)

// Member is a boolean leaf: 1 when the instrument is a member of the group (an orm group id such as
// refdata.IndexGroup("000300.SH") or refdata.FlagGroup("risk_warning")) at the grid time, 0 otherwise.
func Member(group, timeframe string) *Node {
	n := node(opMember, TS)
	n.Spec.TimeFrame = timeframe
	n.Spec.GroupField = group
	return n
}

// IndexMember is Member for the constituents of an index.
func IndexMember(index, timeframe string) *Node { return Member(refdata.IndexGroup(index), timeframe) }

// FlagMember is Member for a flag such as risk_warning or suspended.
func FlagMember(flag, timeframe string) *Node { return Member(refdata.FlagGroup(flag), timeframe) }

func memberValue(src MembershipSource, group string, sid int32, gridMS int64) Numeric {
	if src.Contains(group, sid, gridMS) {
		return Numeric{1, Valid}
	}
	return Numeric{0, Valid}
}

// SectorDemeanBy demeans input within each sector of a classification scheme stored as membership groups
// (refdata.SectorGroup(scheme, code)), read as of each grid time. An instrument without a classification at that
// time yields Missing and is left out of every group.
func SectorDemeanBy(input *Node, scheme string) *Node {
	return sectorBy("sector-demean", input, scheme)
}

// SectorZScoreBy standardizes input (population z-score) within each sector of the scheme.
func SectorZScoreBy(input *Node, scheme string) *Node {
	return sectorBy("sector-zscore", input, scheme)
}

// SectorRankBy is the 0-based ascending average rank of input within each sector of the scheme. An empty
// scheme selects the built-in classification of SectorDemean.
func SectorRankBy(input *Node, scheme string) *Node { return sectorBy("sector-rank", input, scheme) }

// SectorPctRankBy is the [0, 1] rank of input within each sector of the scheme (0.5 in a sector of one).
func SectorPctRankBy(input *Node, scheme string) *Node {
	return sectorBy("sector-pct-rank", input, scheme)
}

func sectorBy(operator string, input *Node, scheme string) *Node {
	n := node(operator, GROUP, input)
	n.Spec.GroupField = strings.TrimSpace(scheme)
	return n
}

// sectorScheme is the membership scheme of a sector operator, "" for the built-in classification and for every
// other operator.
func sectorScheme(spec NodeSpec) string {
	switch spec.Operator {
	case "sector-demean", "sector-zscore", "sector-rank", "sector-pct-rank":
		return spec.GroupField
	}
	return ""
}

// sectorKeyFunc returns the classification lookup of a sector operator at the snapshot's grid time.
func sectorKeyFunc(spec NodeSpec, snapshot *Snapshot, side *sideEval) func(sid int32) (string, bool) {
	scheme := sectorScheme(spec)
	if scheme == "" {
		return func(sid int32) (string, bool) { return sector.Crypto(snapshot.spec.SIDMap[sid]), true }
	}
	src := side.members()
	prefix := refdata.SectorPrefix(scheme)
	grid := snapshot.spec.GridTime
	return func(sid int32) (string, bool) {
		if src == nil {
			return "", false
		}
		return src.GroupCode(prefix, sid, grid)
	}
}
