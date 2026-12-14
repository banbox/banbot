package fcore

import (
	"fmt"
	"sort"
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

// IndexMember is Member for the constituents of an index. index is the bare code ("000300.SH") or the canonical
// group id ("index:000300.SH"); GroupArg validates user input before it gets here.
func IndexMember(index, timeframe string) *Node {
	return Member(refdata.IndexGroup(strings.TrimPrefix(index, refdata.GroupKindIndex+":")), timeframe)
}

// FlagMember is Member for a flag such as risk_warning or suspended; flag is bare or the canonical "flag:" id.
func FlagMember(flag, timeframe string) *Node {
	return Member(refdata.FlagGroup(strings.TrimPrefix(flag, refdata.GroupKindFlag+":")), timeframe)
}

// GroupArg validates the argument of in_index (kind refdata.GroupKindIndex) and has_flag (refdata.GroupKindFlag)
// and returns the bare code. One rule: the argument is the bare code ("000300.SH") or the canonical group id of that
// kind ("index:000300.SH"), the form the membership tables, member() and the universe `group` use. Any other
// "<kind>:" prefix, an empty code or surrounding blanks are errors.
func GroupArg(kind, arg string) (string, error) {
	code := arg
	if head, rest, ok := strings.Cut(arg, ":"); ok {
		if head != kind {
			return "", fmt.Errorf("group %q is not a %s group: write the bare code or %q", arg, kind, kind+":<code>")
		}
		code = rest
	}
	if code == "" || strings.TrimSpace(code) != code || strings.Contains(code, ":") {
		return "", fmt.Errorf("group %q has no %s code", arg, kind)
	}
	return code, nil
}

// MembershipGroupArg validates the argument of member(): the canonical group id "<kind>:<id>".
func MembershipGroupArg(arg string) error {
	kind, id, ok := strings.Cut(arg, ":")
	if !ok || kind == "" || id == "" || strings.TrimSpace(arg) != arg {
		return fmt.Errorf("group %q is not a canonical group id such as %q (in_index and has_flag take the bare code)", arg, refdata.IndexGroup("000300.SH"))
	}
	return nil
}

// GroupCatalog is the optional MembershipSource capability to answer whether a group (or any group under a
// prefix) is stored at all. *refdata.MembershipIndex implements it.
type GroupCatalog interface {
	HasGroup(group string) bool
	HasGroupPrefix(prefix string) bool
}

var _ GroupCatalog = (*refdata.MembershipIndex)(nil)

// CheckMembershipGroups fails when the plan reads a group (member, in_index, has_flag) or a sector scheme the
// source does not store: such a leaf would silently be invalid for every instrument. A source without a catalog
// is not checked. Built-in sectors read no group.
func (p *Plan) CheckMembershipGroups(src MembershipSource) error {
	catalog, ok := src.(GroupCatalog)
	if !ok || p == nil {
		return nil
	}
	var missing []string
	seen := map[string]bool{}
	for _, node := range p.nodes {
		spec := node.spec
		var name string
		switch {
		case spec.Operator == opMember:
			if !catalog.HasGroup(spec.GroupField) {
				name = spec.GroupField
			}
		case sectorScheme(spec) != "":
			if prefix := refdata.SectorPrefix(spec.GroupField); !catalog.HasGroupPrefix(prefix) {
				name = prefix + "*"
			}
		}
		if name != "" && !seen[name] {
			seen[name] = true
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("factor: group not found in the membership store: %s", strings.Join(missing, ", "))
	}
	return nil
}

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
