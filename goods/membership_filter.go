package goods

import (
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// MembershipFilterName is the registry name of MembershipFilter.
const MembershipFilterName = "MembershipFilter"

// Values of MembershipFilter.UnknownGroup.
const (
	UnknownGroupError  = "error"
	UnknownGroupIgnore = "ignore"
)

// MembershipFilter selects instruments by the groups they belong to at the evaluation time T of the refresh:
// index constituents, sectors of a classification scheme, flags (risk warning, suspended). Memberships are the
// intervals [start, end) of the membership store, so an instrument added to a group at T0 is not a member
// before T0 and one removed at T1 is not a member from T1 on.
//
// A group is written as its id ("index:000300.SH", "sector:SW2021:801010.SI", "flag:risk_warning") or as a
// prefix ending with ":" that stands for every group below it ("sector:SW2021:").
//
//   - name: MembershipFilter
//     include: [index:000300.SH]                    # keep members of any of these groups
//     exclude: [flag:risk_warning, flag:suspended]  # then drop members of any of these groups
//
// As the first entry of `pairlists` it is the producer: the universe is the members of the include groups at T
// that the scoped market lists, in symbol order.
type MembershipFilter struct {
	BaseFilter
	Include []string `yaml:"include" mapstructure:"include,omitempty"`
	Exclude []string `yaml:"exclude" mapstructure:"exclude,omitempty"`
	// UnknownGroup says what a configured group without any stored membership means: "error" (default; the
	// group was not synced or is misspelled, so nothing can be said about its members) or "ignore" (the group
	// has no members).
	UnknownGroup string `yaml:"unknown_group" mapstructure:"unknown_group,omitempty"`
}

func init() {
	RegisterFilter(MembershipFilterName, func(base BaseFilter) IFilter {
		return &MembershipFilter{BaseFilter: base}
	})
}

// Validate checks the configuration when the filter is created.
func (f *MembershipFilter) Validate() *errs.Error {
	if len(f.Include) == 0 && len(f.Exclude) == 0 {
		return errs.NewMsg(core.ErrBadConfig, "%s: include or exclude is required", f.Name)
	}
	for _, group := range slices.Concat(f.Include, f.Exclude) {
		kind, _, ok := strings.Cut(group, ":")
		if !ok || kind == "" || strings.TrimSpace(group) != group {
			return errs.NewMsg(core.ErrBadConfig, "%s: bad group %q, want <kind>:<id> like index:000300.SH or a prefix like sector:SW2021:", f.Name, group)
		}
	}
	switch f.UnknownGroup {
	case "", UnknownGroupError, UnknownGroupIgnore:
	default:
		return errs.NewMsg(core.ErrBadConfig, "%s: unknown_group must be %q or %q, got %q", f.Name, UnknownGroupError, UnknownGroupIgnore, f.UnknownGroup)
	}
	return nil
}

func (f *MembershipFilter) Filter(pairs []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

func isGroupPrefix(group string) bool { return strings.HasSuffix(group, ":") }

// groupNames expands a configured group to the stored groups it stands for.
func groupNames(stored []string, group string) []string {
	if !isGroupPrefix(group) {
		if _, ok := slices.BinarySearch(stored, group); ok {
			return []string{group}
		}
		return nil
	}
	var res []string
	start, _ := slices.BinarySearch(stored, group)
	for _, name := range stored[start:] {
		if !strings.HasPrefix(name, group) {
			break
		}
		res = append(res, name)
	}
	return res
}

// load returns the index of the configured groups for tMS, after checking that every group has stored rows.
func (f *MembershipFilter) load(deps *RuntimeDeps, tMS int64) (*refdata.MembershipIndex, *errs.Error) {
	if err := f.Validate(); err != nil {
		return nil, err
	}
	groups := slices.Concat(f.Include, f.Exclude)
	idx, err := deps.refData().membership(deps, f.Name, groups, tMS)
	if err != nil {
		return nil, err
	}
	if f.UnknownGroup != UnknownGroupIgnore {
		stored := idx.Groups()
		for _, group := range groups {
			if len(groupNames(stored, group)) == 0 {
				return nil, errs.NewMsg(core.ErrBadConfig, "%s: membership group %s has no stored rows: sync it, fix the name, or set unknown_group: ignore", f.Name, group)
			}
		}
	}
	return idx, nil
}

// memberOfAny reports whether sid is a member of one of groups at tMS.
func memberOfAny(idx *refdata.MembershipIndex, groups []string, sid int32, tMS int64) bool {
	for _, group := range groups {
		if isGroupPrefix(group) {
			if _, ok := idx.GroupCode(group, sid, tMS); ok {
				return true
			}
		} else if idx.Contains(group, sid, tMS) {
			return true
		}
	}
	return false
}

func (f *MembershipFilter) FilterRuntime(deps *RuntimeDeps, pairs []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	tMS, err := deps.evalTime(f.Name, timeMS)
	if err != nil {
		return nil, err
	}
	idx, err := f.load(deps, tMS)
	if err != nil {
		return nil, err
	}
	sids, err := deps.pairSids(pairs)
	if err != nil {
		return nil, err
	}
	res := make([]string, 0, len(pairs))
	for i, pair := range pairs {
		if len(f.Include) > 0 && !memberOfAny(idx, f.Include, sids[i], tMS) {
			continue
		}
		if memberOfAny(idx, f.Exclude, sids[i], tMS) {
			continue
		}
		res = append(res, pair)
	}
	if runtimeShowLog(deps) {
		log.Info("MembershipFilter", zap.Int64("asof", tMS), zap.Int("in", len(pairs)), zap.Int("out", len(res)))
	}
	return res, nil
}

// Produce produces the members of the include groups at the evaluation time, without the
// members of the exclude groups. Only instruments of the scoped market that its data venue lists are produced:
// the refresh registers every produced symbol against the venue's market table.
func (f *MembershipFilter) Produce(deps *RuntimeDeps, timeMS int64) (*Production, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	if len(f.Include) == 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "%s: include is required to produce the universe", f.Name)
	}
	if deps.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for %s", f.Name)
	}
	if deps.Exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for %s", f.Name)
	}
	tMS, err := deps.evalTime(f.Name, timeMS)
	if err != nil {
		return nil, err
	}
	idx, err := f.load(deps, tMS)
	if err != nil {
		return nil, err
	}
	stored := idx.Groups()
	seen := make(map[int32]bool)
	res := make([]string, 0)
	members, unlisted := 0, 0
	for _, group := range f.Include {
		for _, name := range groupNames(stored, group) {
			for _, sid := range idx.MembersAt(name, tMS) {
				if seen[sid] {
					continue
				}
				seen[sid] = true
				if memberOfAny(idx, f.Exclude, sid, tMS) {
					continue
				}
				members++
				ins := deps.Symbols.BySID(sid)
				if ins == nil || (deps.Market != nil && !deps.Symbols.InMarket(ins, deps.Market)) {
					continue // an instrument of another market, or one this runtime does not know
				}
				if _, lookErr := download.LookupVenueMarket(deps.Exchange, ins.Symbol); lookErr != nil {
					unlisted++
					continue
				}
				res = append(res, ins.Symbol)
			}
		}
	}
	slices.Sort(res)
	res = slices.Compact(res)
	if runtimeShowLog(deps) {
		log.Info("MembershipFilter universe", zap.Strings("groups", f.Include), zap.Int64("asof", tMS),
			zap.Int("members", members), zap.Int("produced", len(res)), zap.Int("not_listed_by_venue", unlisted))
	}
	return &Production{Symbols: res}, nil
}
