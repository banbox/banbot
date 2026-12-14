package refdata

import (
	"context"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// MembershipIndex is an immutable in-memory copy of the membership of some groups for hot paths (universe
// filters, factor neutralisation, risk-warning checks): build it once per run or refresh, share it between
// goroutines, replace it as a whole. Lookups do not allocate.
//
// Intervals of one instrument in one group may touch or overlap (a vendor splits an interval when the weight
// changes, two sources disagree on a date): an instrument is a member at T when any of its intervals contains T.
type MembershipIndex struct {
	names  []string // ascending
	byName map[string]int32
	groups []membershipGroup
	bySid  map[int32][]membershipSpan // ascending by group index, then start
}

// membershipGroup holds the intervals of a group, grouped by instrument and ascending by start time.
type membershipGroup struct {
	sids   []int32 // ascending, distinct
	off    []int32 // intervals of sids[i] are [off[i], off[i+1])
	start  []int64
	end    []int64 // exclusive; math.MaxInt64 while open
	maxEnd []int64 // the largest end among the intervals of the instrument up to this one
	weight []float64
}

type membershipSpan struct {
	group      int32
	start, end int64
}

// NewMembershipIndex builds an index from intervals (any order; nil and invalid rows are skipped).
func NewMembershipIndex(rows []*Membership) *MembershipIndex {
	items := make([]*Membership, 0, len(rows))
	for _, row := range rows {
		if row != nil && row.Validate() == nil {
			items = append(items, row)
		}
	}
	slices.SortStableFunc(items, func(a, b *Membership) int {
		if c := strings.Compare(a.Group, b.Group); c != 0 {
			return c
		}
		if a.Sid != b.Sid {
			return int(a.Sid) - int(b.Sid)
		}
		if a.StartMS != b.StartMS {
			if a.StartMS < b.StartMS {
				return -1
			}
			return 1
		}
		return 0
	})
	idx := &MembershipIndex{byName: make(map[string]int32), bySid: make(map[int32][]membershipSpan)}
	var cur *membershipGroup
	for i, row := range items {
		if i == 0 || row.Group != items[i-1].Group {
			if cur != nil {
				cur.off = append(cur.off, int32(len(cur.start)))
			}
			idx.byName[row.Group] = int32(len(idx.names))
			idx.names = append(idx.names, row.Group)
			idx.groups = append(idx.groups, membershipGroup{})
			cur = &idx.groups[len(idx.groups)-1]
		}
		end := row.EndMS
		if end == 0 {
			end = math.MaxInt64
		}
		maxEnd := end
		if n := len(cur.sids); n == 0 || cur.sids[n-1] != row.Sid {
			cur.sids = append(cur.sids, row.Sid)
			cur.off = append(cur.off, int32(len(cur.start)))
		} else if prev := cur.maxEnd[len(cur.maxEnd)-1]; prev > maxEnd {
			maxEnd = prev
		}
		cur.start = append(cur.start, row.StartMS)
		cur.end = append(cur.end, end)
		cur.maxEnd = append(cur.maxEnd, maxEnd)
		cur.weight = append(cur.weight, row.Weight)
		idx.bySid[row.Sid] = append(idx.bySid[row.Sid], membershipSpan{group: int32(len(idx.names) - 1), start: row.StartMS, end: end})
	}
	if cur != nil {
		cur.off = append(cur.off, int32(len(cur.start)))
	}
	return idx
}

// LoadMembershipIndex reads groups into an index. An argument that ends with ":" is a prefix and selects every
// stored group that starts with it ("sector:SW2021:"); any other argument is one group. Without arguments every
// stored group is loaded.
func LoadMembershipIndex(ctx context.Context, q *storage.Queries, groups ...string) (*MembershipIndex, *errs.Error) {
	var f membershipFilter
	if len(groups) > 0 {
		var all []string
		seen := make(map[string]bool)
		for _, name := range groups {
			if !strings.HasSuffix(name, ":") {
				if !seen[name] {
					seen[name] = true
					f.groups = append(f.groups, name)
				}
				continue
			}
			if all == nil {
				list, err := On(q).ListMembershipGroups(ctx, "")
				if err != nil {
					return nil, err
				}
				all = append(make([]string, 0, len(list)), list...)
			}
			for _, stored := range all {
				if strings.HasPrefix(stored, name) && !seen[stored] {
					seen[stored] = true
					f.groups = append(f.groups, stored)
				}
			}
		}
		if len(f.groups) == 0 {
			return NewMembershipIndex(nil), nil
		}
	}
	rows, err := On(q).readMemberships(ctx, f)
	if err != nil {
		return nil, err
	}
	return NewMembershipIndex(rows), nil
}

// Groups returns the names of the indexed groups, ascending.
func (x *MembershipIndex) Groups() []string {
	if x == nil {
		return nil
	}
	return slices.Clone(x.names)
}

// HasGroup reports whether the group is stored (it has at least one interval).
func (x *MembershipIndex) HasGroup(group string) bool {
	if x == nil {
		return false
	}
	_, found := slices.BinarySearch(x.names, group)
	return found
}

// HasGroupPrefix reports whether any stored group starts with prefix.
func (x *MembershipIndex) HasGroupPrefix(prefix string) bool {
	if x == nil {
		return false
	}
	lo, hi := x.prefixRange(prefix)
	return hi > lo
}

// Len returns the number of indexed intervals.
func (x *MembershipIndex) Len() int {
	n := 0
	if x != nil {
		for i := range x.groups {
			n += len(x.groups[i].start)
		}
	}
	return n
}

// locate returns the group and the position of the last interval of sid that starts at or before tMS, and the
// first interval position of sid. pos < lo when there is none.
func (x *MembershipIndex) locate(group string, sid int32, tMS int64) (g *membershipGroup, pos, lo int) {
	if x == nil {
		return nil, -1, 0
	}
	gi, ok := x.byName[group]
	if !ok {
		return nil, -1, 0
	}
	g = &x.groups[gi]
	a, b := 0, len(g.sids)
	for a < b {
		m := int(uint(a+b) >> 1)
		if g.sids[m] < sid {
			a = m + 1
		} else {
			b = m
		}
	}
	if a == len(g.sids) || g.sids[a] != sid {
		return nil, -1, 0
	}
	lo, hi := int(g.off[a]), int(g.off[a+1])
	a, b = lo, hi
	for a < b {
		m := int(uint(a+b) >> 1)
		if g.start[m] <= tMS {
			a = m + 1
		} else {
			b = m
		}
	}
	return g, a - 1, lo
}

// Contains reports whether sid is a member of group at tMS. O(log n), no allocation.
func (x *MembershipIndex) Contains(group string, sid int32, tMS int64) bool {
	g, pos, lo := x.locate(group, sid, tMS)
	return g != nil && pos >= lo && g.maxEnd[pos] > tMS
}

// Weight returns the weight of sid in group at tMS: of the latest interval that contains tMS. ok is false when
// sid is not a member then.
func (x *MembershipIndex) Weight(group string, sid int32, tMS int64) (weight float64, ok bool) {
	g, pos, lo := x.locate(group, sid, tMS)
	if g == nil {
		return 0, false
	}
	for ; pos >= lo && g.maxEnd[pos] > tMS; pos-- {
		if g.end[pos] > tMS {
			return g.weight[pos], true
		}
	}
	return 0, false
}

// MembersAt returns the members of group at tMS, ascending by sid.
func (x *MembershipIndex) MembersAt(group string, tMS int64) []int32 {
	if x == nil {
		return nil
	}
	gi, ok := x.byName[group]
	if !ok {
		return nil
	}
	g := &x.groups[gi]
	var out []int32
	for i, sid := range g.sids {
		lo, hi := int(g.off[i]), int(g.off[i+1])
		pos := lo + sort.Search(hi-lo, func(k int) bool { return g.start[lo+k] > tMS }) - 1
		if pos >= lo && g.maxEnd[pos] > tMS {
			out = append(out, sid)
		}
	}
	return out
}

// prefixRange returns the half-open range of group indexes whose names start with prefix.
func (x *MembershipIndex) prefixRange(prefix string) (lo, hi int32) {
	a, b := 0, len(x.names)
	for a < b {
		m := int(uint(a+b) >> 1)
		if x.names[m] < prefix {
			a = m + 1
		} else {
			b = m
		}
	}
	lo = int32(a)
	b = len(x.names)
	for a < b {
		m := int(uint(a+b) >> 1)
		if strings.HasPrefix(x.names[m], prefix) {
			a = m + 1
		} else {
			b = m
		}
	}
	return lo, int32(a)
}

// spansOf returns the intervals of sid in the groups that start with prefix.
func (x *MembershipIndex) spansOf(prefix string, sid int32) []membershipSpan {
	if x == nil {
		return nil
	}
	spans := x.bySid[sid]
	if len(spans) == 0 {
		return nil
	}
	lo, hi := x.prefixRange(prefix)
	a, b := 0, len(spans)
	for a < b {
		m := int(uint(a+b) >> 1)
		if spans[m].group < lo {
			a = m + 1
		} else {
			b = m
		}
	}
	first := a
	for a < len(spans) && spans[a].group < hi {
		a++
	}
	return spans[first:a]
}

// GroupsOf returns the groups starting with prefix that sid is a member of at tMS, ascending.
func (x *MembershipIndex) GroupsOf(prefix string, sid int32, tMS int64) []string {
	var out []string
	last := int32(-1)
	for _, span := range x.spansOf(prefix, sid) {
		if span.group != last && span.start <= tMS && tMS < span.end {
			out = append(out, x.names[span.group])
			last = span.group
		}
	}
	return out
}

// GroupCode answers "which group under prefix is sid in at tMS": the name after prefix of the group sid is a
// member of ("sector:SW2021:" gives the sector code). When sid is in several, the membership that began last
// wins (the classification in force), then the smaller name. O(log n) plus the memberships of sid under prefix,
// no allocation.
func (x *MembershipIndex) GroupCode(prefix string, sid int32, tMS int64) (string, bool) {
	best, bestStart := int32(-1), int64(math.MinInt64)
	for _, span := range x.spansOf(prefix, sid) {
		if span.start <= tMS && tMS < span.end && (best < 0 || span.start > bestStart) {
			best, bestStart = span.group, span.start
		}
	}
	if best < 0 {
		return "", false
	}
	return x.names[best][len(prefix):], true
}
