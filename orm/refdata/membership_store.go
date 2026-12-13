package refdata

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// Membership says which instruments belong to a named group over time: the constituents of an index, the
// members of an industry sector, the instruments carrying a status flag. One row is one interval
// [StartMS, EndMS) of one instrument in one group under the logical key (group, sid, start_ms).
//
// QuestDB: membership_q is append-only. Every save or removal writes a new version of the key (ts = reserved
// metadata version), reads take the newest version with LATEST BY and drop tombstones. The table is never
// compacted: a group has a few rows per member, and the old versions record what a vendor restated.
//
// TimescaleDB/PostgreSQL: membership has one row per key, written inside a transaction; a removal deletes it.
const (
	membershipTableQ  = "membership_q"
	membershipTablePg = "membership"
)

// Kinds of groups and the flags banbot reads. Group names are data ("<kind>:<id>", see banexg.GroupID): the
// store gives them no meaning beyond the prefix a reader asks for.
const (
	GroupKindIndex  = banexg.GroupIndex
	GroupKindSector = banexg.GroupSector
	GroupKindFlag   = banexg.GroupFlag
)

// IndexGroup names the constituents of an index: "index:000300.SH".
func IndexGroup(symbol string) string { return banexg.GroupID(GroupKindIndex, symbol) }

// SectorGroup names the members of a sector of a classification scheme: "sector:SW2021:801010.SI".
func SectorGroup(scheme, code string) string { return banexg.GroupID(GroupKindSector, scheme, code) }

// SectorPrefix is the common prefix of every sector of a scheme ("sector:SW2021:"), the prefix argument of
// MembershipIndex.GroupCode and GroupsOf.
func SectorPrefix(scheme string) string { return banexg.GroupID(GroupKindSector, scheme, "") }

// FlagGroup names the instruments carrying a flag: "flag:risk_warning".
func FlagGroup(flag string) string { return banexg.GroupID(GroupKindFlag, flag) }

// Groups of the flags banexg defines.
var (
	GroupRiskWarning = FlagGroup(banexg.FlagRiskWarning)
	GroupSuspended   = FlagGroup(banexg.FlagSuspended)
)

// Membership is one interval of an instrument in a group. EndMS is exclusive, 0 while the instrument is still
// a member. StartMS 0 means the membership began before the history of its source. Weight is the weight in the
// group in decimal (0.05 = 5%), 0 when the source has none.
type Membership struct {
	Group   string
	Sid     int32
	StartMS int64
	EndMS   int64
	Weight  float64
}

type membershipKey struct {
	sid     int32
	startMS int64
}

type membershipRow struct {
	Membership
	deleted bool
}

func (m *Membership) key() membershipKey { return membershipKey{sid: m.Sid, startMS: m.StartMS} }

// Covers reports whether the interval contains tMS.
func (m *Membership) Covers(tMS int64) bool {
	return m.StartMS <= tMS && (m.EndMS == 0 || tMS < m.EndMS)
}

func validMembershipGroup(group string) error {
	if group == "" || len(group) > 200 {
		return fmt.Errorf("membership group %q must have 1 to 200 characters", group)
	}
	for _, r := range group {
		if r < 0x20 || r == 0x7f || r == '\'' || r == '\\' || r == '%' {
			return fmt.Errorf("membership group %q holds a control character, quote, backslash or percent sign", group)
		}
	}
	return nil
}

func (m *Membership) Validate() error {
	if m == nil {
		return fmt.Errorf("membership is nil")
	}
	if err := validMembershipGroup(m.Group); err != nil {
		return err
	}
	if m.Sid <= 0 || m.StartMS < 0 {
		return fmt.Errorf("membership of %s needs a sid and a start time: sid=%d start_ms=%d", m.Group, m.Sid, m.StartMS)
	}
	if m.EndMS != 0 && m.EndMS <= m.StartMS {
		return fmt.Errorf("membership of sid %d in %s ends at %d, not after its start %d", m.Sid, m.Group, m.EndMS, m.StartMS)
	}
	if !(m.Weight >= 0) || math.IsInf(m.Weight, 0) {
		return fmt.Errorf("membership of sid %d in %s has an invalid weight %v", m.Sid, m.Group, m.Weight)
	}
	return nil
}

// SchemaStep is the schema step of the membership tables; the composition root passes it to EnsureSchema.
func SchemaStep() storage.RefSchemaStep {
	return storage.RefSchemaStep{Name: "membership",
		Quest: func(ctx context.Context, db storage.QuestExecer) error {
			return ensureSpecs(ctx, &storage.QuestBackend{}, db, membershipSpec, membershipSyncSpec)
		},
		Pg: func(ctx context.Context, db storage.PgSchemaDB) error {
			return ensureSpecs(ctx, &storage.PgBackend{}, db, membershipSpec, membershipSyncSpec)
		}}
}

// membershipSpec and membershipSyncSpec declare the two tables; both backends generate their DDL from them.
var (
	membershipSpec = &storage.TableSpec{
		Quest: membershipTableQ, Pg: membershipTablePg, PgIndexes: []string{"sid"},
		Cols: []storage.ColSpec{
			{Name: "grp", Type: storage.ColSymbol, Key: true, QuestCapacity: 4096},
			{Name: "sid", Type: storage.ColInt32, Key: true},
			{Name: "start_ms", Type: storage.ColInt64, Key: true},
			{Name: "end_ms", Type: storage.ColInt64},
			{Name: "weight", Type: storage.ColFloat64},
		},
	}
	membershipSyncSpec = &storage.TableSpec{
		Quest: membershipSyncTableQ, Pg: membershipSyncTablePg,
		Cols: []storage.ColSpec{
			{Name: "grp", Type: storage.ColSymbol, Key: true, QuestCapacity: 4096},
			{Name: "source", Type: storage.ColSymbol, Key: true},
			{Name: "through_ms", Type: storage.ColInt64},
			{Name: "snapshot_ms", Type: storage.ColInt64},
			{Name: "updated_ms", Type: storage.ColInt64},
		},
	}
)

// membershipTable is the versioned table of group memberships, scoped by group. A removal deletes the row on
// TimescaleDB and is a tombstone version on QuestDB.
var membershipTable = storage.NewVersionedTable(storage.VersionedSpec[membershipKey, membershipRow]{
	Table:  membershipSpec,
	Scope:  "grp",
	Select: []string{"grp", "sid", "start_ms", "end_ms", "weight"},
	Key:    func(r *membershipRow) membershipKey { return r.key() },
	Args: func(r *membershipRow) []any {
		return []any{r.Group, r.Sid, r.StartMS, r.EndMS, r.Weight}
	},
	Scan: func(scan func(dest ...any) error, row *membershipRow) error {
		var group *string
		var endMS *int64
		var weight *float64
		if err := scan(&group, &row.Sid, &row.StartMS, &endMS, &weight); err != nil {
			return err
		}
		row.Group = orm.StrOrEmpty(group)
		if endMS != nil {
			row.EndMS = *endMS
		}
		if weight != nil {
			row.Weight = *weight
		}
		return nil
	},
	Deleted:    func(r *membershipRow) bool { return r.deleted },
	SetDeleted: func(r *membershipRow, v bool) { r.deleted = v },
	Less: func(a, b *membershipRow) int {
		if a.Sid != b.Sid {
			return cmp.Compare(a.Sid, b.Sid)
		}
		return cmp.Compare(a.StartMS, b.StartMS)
	},
})

// ensureSpecs creates the tables of specs on a backend.
func ensureSpecs(ctx context.Context, b storage.Backend, db storage.QuestExecer, specs ...*storage.TableSpec) error {
	for _, spec := range specs {
		for _, ddl := range b.DDL(spec) {
			if _, err := db.Exec(ctx, ddl); err != nil {
				return err
			}
		}
	}
	return nil
}

// membershipFilter selects the rows of a read. Empty fields do not filter.
type membershipFilter struct {
	groups  []string // exact group names
	sids    []int32
	atMS    int64 // with asOf: intervals containing atMS
	asOf    bool
	deleted bool // include tombstones (QuestDB)
}

// currentFilter turns the filter into the key and fact conditions of a current-version read. Only key columns
// are filtered before the per-key reduction (they commute with it); facts are filtered on its result.
func (f membershipFilter) currentFilter() (storage.CurrentFilter, error) {
	cf := storage.CurrentFilter{Tombstones: f.deleted}
	switch len(f.groups) {
	case 0:
	case 1:
		cf.Keys = append(cf.Keys, storage.Eq("grp", f.groups[0]))
	default:
		quoted := make([]string, len(f.groups))
		for i, group := range f.groups {
			if err := validMembershipGroup(group); err != nil {
				return cf, err
			}
			quoted[i] = "'" + group + "'"
		}
		cf.Keys = append(cf.Keys, storage.Raw("grp IN ("+strings.Join(quoted, ",")+")"))
	}
	if len(f.sids) > 0 {
		cf.Keys = append(cf.Keys, storage.InInts("sid", f.sids))
	}
	if f.asOf {
		at := f.atMS
		cf.Facts = append(cf.Facts, func(arg func(any) string) string {
			p := arg(at)
			return "start_ms <= " + p + " AND (end_ms = 0 OR end_ms > " + p + ")"
		})
	}
	return cf, nil
}

func (q Store) listMembershipRows(ctx context.Context, f membershipFilter) ([]membershipRow, error) {
	cf, err := f.currentFilter()
	if err != nil {
		return nil, err
	}
	return membershipTable.Current(ctx, q.Queries, cf, " ORDER BY grp, sid, start_ms")
}

// selectMembership reads one projection of the current memberships with the table read-locked.
func (q Store) selectMembership(ctx context.Context, cols string, f membershipFilter, tail string) (pgx.Rows, func(), error) {
	cf, err := f.currentFilter()
	if err != nil {
		return nil, nil, err
	}
	b := q.Backend()
	unlock, err := b.ReadLock(ctx, b.Table(membershipSpec))
	if err != nil {
		return nil, nil, err
	}
	sqlText, args := b.SelectCurrent(membershipSpec, []string{cols}, cf, tail)
	rows, err := q.DB.Query(ctx, sqlText, args...)
	if err != nil {
		unlock()
		return nil, nil, err
	}
	return rows, func() { rows.Close(); unlock() }, nil
}

func (q Store) readMemberships(ctx context.Context, f membershipFilter) ([]*Membership, *errs.Error) {
	rows, err := q.listMembershipRows(ctx, f)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	out := make([]*Membership, 0, len(rows))
	for i := range rows {
		if !rows[i].deleted {
			out = append(out, &rows[i].Membership)
		}
	}
	return out, nil
}

// ListMemberships returns the stored intervals of a group, ascending by group, sid and start time. sids
// restricts the result to those instruments; an empty group lists every group (of sids).
func (q Store) ListMemberships(ctx context.Context, group string, sids []int32) ([]*Membership, *errs.Error) {
	f := membershipFilter{sids: sids}
	if group != "" {
		f.groups = []string{group}
	}
	return q.readMemberships(ctx, f)
}

// ListMembershipGroups returns the names of the groups that have members and start with prefix, ascending.
func (q Store) ListMembershipGroups(ctx context.Context, prefix string) ([]string, *errs.Error) {
	rows, done, err := q.selectMembership(ctx, "DISTINCT grp", membershipFilter{}, " ORDER BY grp")
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer done()
	var out []string
	for rows.Next() {
		var group *string
		if err := rows.Scan(&group); err != nil {
			return nil, storage.NewDbErr(core.ErrDbReadFail, err)
		}
		// The prefix is matched here: the group list is short, and LIKE on a symbol column with a bound
		// pattern is not portable between the backends.
		if name := orm.StrOrEmpty(group); name != "" && strings.HasPrefix(name, prefix) {
			out = append(out, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	sort.Strings(out)
	return out, nil
}

// MembersAt returns the sids that are members of group at tMS, ascending. The as-of filter runs in SQL.
func (q Store) MembersAt(ctx context.Context, group string, tMS int64) ([]int32, *errs.Error) {
	rows, done, err := q.selectMembership(ctx, "DISTINCT sid", membershipFilter{groups: []string{group}, atMS: tMS, asOf: true}, " ORDER BY sid")
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer done()
	var out []int32
	for rows.Next() {
		var sid int32
		if err := rows.Scan(&sid); err != nil {
			return nil, storage.NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, sid)
	}
	if err := rows.Err(); err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return out, nil
}

// SaveMemberships upserts intervals by (group, sid, start time). It is idempotent: an interval whose stored end
// and weight are unchanged is not rewritten, and a removed interval that is saved again becomes live. Closing an
// interval is saving its key with an EndMS. Of several items with one key the last wins.
//
// QuestDB: per group the diff is planned only after earlier WAL transactions of the table are applied, the new
// versions get reserved, strictly increasing timestamps, and the call returns after the last version can be
// read back. A visibility timeout is a retryable core.ErrDbReadFail: the versions stay written, and a retry
// finds them and writes nothing.
func (q Store) SaveMemberships(ctx context.Context, rows []*Membership) *errs.Error {
	_, err := q.saveMemberships(ctx, rows)
	return err
}

// saveMemberships is SaveMemberships returning how many rows were written.
func (q Store) saveMemberships(ctx context.Context, rows []*Membership) (int, *errs.Error) {
	byGroup, groups, err := groupMemberships(rows)
	if err != nil {
		return 0, err
	}
	written := 0
	for _, group := range groups {
		want := byGroup[group]
		n, err := q.writeMemberships(ctx, group, func(stored map[membershipKey]membershipRow) []membershipRow {
			var writes []membershipRow
			for key, item := range want {
				if old, ok := stored[key]; ok && !old.deleted && old.EndMS == item.EndMS && old.Weight == item.Weight {
					continue
				}
				writes = append(writes, membershipRow{Membership: *item})
			}
			return writes
		})
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// DelMemberships removes the intervals with the keys (group, sid, start time) of rows: a tombstone version on
// QuestDB, a deleted row on TimescaleDB. Keys that are not stored are ignored.
func (q Store) DelMemberships(ctx context.Context, rows []*Membership) *errs.Error {
	byGroup, groups, err := groupMemberships(rows)
	if err != nil {
		return err
	}
	for _, group := range groups {
		want := byGroup[group]
		if _, err := q.writeMemberships(ctx, group, func(stored map[membershipKey]membershipRow) []membershipRow {
			var writes []membershipRow
			for key := range want {
				if row, ok := stored[key]; ok && !row.deleted {
					row.deleted = true
					writes = append(writes, row)
				}
			}
			return writes
		}); err != nil {
			return err
		}
	}
	return nil
}

func groupMemberships(rows []*Membership) (map[string]map[membershipKey]*Membership, []string, *errs.Error) {
	byGroup := make(map[string]map[membershipKey]*Membership)
	for _, item := range rows {
		if err := item.Validate(); err != nil {
			return nil, nil, errs.New(core.ErrBadConfig, err)
		}
		group := byGroup[item.Group]
		if group == nil {
			group = make(map[membershipKey]*Membership)
			byGroup[item.Group] = group
		}
		cp := *item
		group[cp.key()] = &cp
	}
	groups := make([]string, 0, len(byGroup))
	for group := range byGroup {
		groups = append(groups, group)
	}
	sort.Strings(groups)
	return byGroup, groups, nil
}

// writeMemberships runs one read-plan-write cycle for a group: plan receives the current row of every key
// (tombstones included) and returns the rows to write.
func (q Store) writeMemberships(ctx context.Context, group string, plan func(map[membershipKey]membershipRow) []membershipRow) (int, *errs.Error) {
	if err := validMembershipGroup(group); err != nil {
		return 0, errs.New(core.ErrBadConfig, err)
	}
	return membershipTable.Write(ctx, q.Queries, group, plan)
}

// MembershipSpecs are the table declarations of the membership and membership sync tables, for the read-model
// contract that lists their columns.
func MembershipSpecs() (membership, sync *storage.TableSpec) {
	return membershipSpec, membershipSyncSpec
}
