package orm

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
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

	// membershipBatch bounds one QuestDB INSERT: 6 bound parameters per row.
	membershipBatch = 1000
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

func (m *Membership) validate() error {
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

func init() {
	versionedMetaTables[membershipTableQ] = true
	versionedMetaTables[membershipSyncTableQ] = true
	registerRefSchema("membership", ensureMembershipQuest, ensureMembershipPg)
}

var membershipQuestDDL = []string{
	`CREATE TABLE IF NOT EXISTS ` + membershipTableQ + ` (
  ts         TIMESTAMP,
  grp        SYMBOL CAPACITY 4096,
  sid        INT,
  start_ms   LONG,
  end_ms     LONG,
  weight     DOUBLE,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(grp, sid, start_ms, ts)`,
	`CREATE TABLE IF NOT EXISTS ` + membershipSyncTableQ + ` (
  ts          TIMESTAMP,
  grp         SYMBOL CAPACITY 4096,
  source      SYMBOL,
  through_ms  LONG,
  snapshot_ms LONG,
  updated_ms  LONG,
  is_deleted  BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(grp, source, ts)`,
}

var membershipPgDDL = []string{
	`CREATE TABLE IF NOT EXISTS public.` + membershipTablePg + ` (
    grp      text   NOT NULL,
    sid      int4   NOT NULL,
    start_ms int8   NOT NULL,
    end_ms   int8   NOT NULL DEFAULT 0,
    weight   float8 NOT NULL DEFAULT 0,
    PRIMARY KEY (grp, sid, start_ms)
)`,
	`CREATE INDEX IF NOT EXISTS ` + membershipTablePg + `_sid_idx ON public.` + membershipTablePg + ` (sid)`,
	`CREATE TABLE IF NOT EXISTS public.` + membershipSyncTablePg + ` (
    grp         text NOT NULL,
    source      text NOT NULL,
    through_ms  int8 NOT NULL DEFAULT 0,
    snapshot_ms int8 NOT NULL DEFAULT 0,
    updated_ms  int8 NOT NULL DEFAULT 0,
    PRIMARY KEY (grp, source)
)`,
}

func ensureMembershipQuest(ctx context.Context, db questExecer) error {
	for _, ddl := range membershipQuestDDL {
		if _, err := db.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

func ensureMembershipPg(ctx context.Context, db pgSchemaDB) error {
	for _, ddl := range membershipPgDDL {
		if _, err := db.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

// membershipWriteLocks serializes the writers of one group of one storage inside this process, so a writer
// never plans from rows another local writer has inserted but QuestDB has not applied.
var membershipWriteLocks sync.Map // root + "\x00" + group -> *sync.Mutex

func lockMembershipWriter(root, group string) func() {
	lock, _ := membershipWriteLocks.LoadOrStore(root+"\x00"+group, &sync.Mutex{})
	lock.(*sync.Mutex).Lock()
	return lock.(*sync.Mutex).Unlock
}

func (q *Queries) membershipTable() string {
	if q.isQuestDB() {
		return membershipTableQ
	}
	return membershipTablePg
}

func sqlIntList(sids []int32) string {
	var b strings.Builder
	for i, sid := range sids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(int64(sid), 10))
	}
	return b.String()
}

// membershipFilter selects the rows of a read. Empty fields do not filter.
type membershipFilter struct {
	groups  []string // exact group names
	sids    []int32
	atMS    int64 // with asOf: intervals containing atMS
	asOf    bool
	deleted bool // include tombstones (QuestDB)
}

// membershipSelect builds the read of the current row of every key that passes the filter. Only key columns are
// filtered inside the LATEST BY query (they commute with it); facts are filtered on its result.
func (q *Queries) membershipSelect(cols string, f membershipFilter, tail string) (string, []any, error) {
	var keyConds, factConds []string
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	switch len(f.groups) {
	case 0:
	case 1:
		keyConds = append(keyConds, "grp = "+arg(f.groups[0]))
	default:
		quoted := make([]string, len(f.groups))
		for i, group := range f.groups {
			if err := validMembershipGroup(group); err != nil {
				return "", nil, err
			}
			quoted[i] = "'" + group + "'"
		}
		keyConds = append(keyConds, "grp IN ("+strings.Join(quoted, ",")+")")
	}
	if len(f.sids) > 0 {
		keyConds = append(keyConds, "sid IN ("+sqlIntList(f.sids)+")")
	}
	if f.asOf {
		at := arg(f.atMS)
		factConds = append(factConds, "start_ms <= "+at, "(end_ms = 0 OR end_ms > "+at+")")
	}
	where := func(conds []string) string {
		if len(conds) == 0 {
			return ""
		}
		return " WHERE " + strings.Join(conds, " AND ")
	}
	if !q.isQuestDB() {
		return "SELECT " + cols + " FROM " + membershipTablePg + where(append(keyConds, factConds...)) + tail, args, nil
	}
	if !f.deleted {
		factConds = append([]string{"coalesce(is_deleted, false) = false"}, factConds...)
	}
	inner := "SELECT * FROM " + membershipTableQ + " LATEST BY grp, sid, start_ms" + where(keyConds)
	return "SELECT " + cols + " FROM (" + inner + ")" + where(factConds) + tail, args, nil
}

func (q *Queries) listMembershipRows(ctx context.Context, f membershipFilter) ([]membershipRow, error) {
	cols := "grp, sid, start_ms, end_ms, weight"
	if q.isQuestDB() {
		cols += ", is_deleted"
	}
	sqlText, args, err := q.membershipSelect(cols, f, " ORDER BY grp, sid, start_ms")
	if err != nil {
		return nil, err
	}
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	quest := q.isQuestDB()
	var out []membershipRow
	for rows.Next() {
		var row membershipRow
		var group *string
		var endMS *int64
		var weight *float64
		var deleted *bool
		dest := []any{&group, &row.Sid, &row.StartMS, &endMS, &weight}
		if quest {
			dest = append(dest, &deleted)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row.Group = strOrEmpty(group)
		if endMS != nil {
			row.EndMS = *endMS
		}
		if weight != nil {
			row.Weight = *weight
		}
		row.deleted = deleted != nil && *deleted
		out = append(out, row)
	}
	return out, rows.Err()
}

func (q *Queries) readMemberships(ctx context.Context, f membershipFilter) ([]*Membership, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(membershipTableQ)
		defer unlock()
	}
	rows, err := q.listMembershipRows(ctx, f)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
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
func (q *Queries) ListMemberships(ctx context.Context, group string, sids []int32) ([]*Membership, *errs.Error) {
	f := membershipFilter{sids: sids}
	if group != "" {
		f.groups = []string{group}
	}
	return q.readMemberships(ctx, f)
}

// ListMembershipGroups returns the names of the groups that have members and start with prefix, ascending.
func (q *Queries) ListMembershipGroups(ctx context.Context, prefix string) ([]string, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(membershipTableQ)
		defer unlock()
	}
	sqlText, args, err := q.membershipSelect("DISTINCT grp", membershipFilter{}, " ORDER BY grp")
	if err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var group *string
		if err := rows.Scan(&group); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		// The prefix is matched here: the group list is short, and LIKE on a symbol column with a bound
		// pattern is not portable between the backends.
		if name := strOrEmpty(group); name != "" && strings.HasPrefix(name, prefix) {
			out = append(out, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	sort.Strings(out)
	return out, nil
}

// MembersAt returns the sids that are members of group at tMS, ascending. The as-of filter runs in SQL.
func (q *Queries) MembersAt(ctx context.Context, group string, tMS int64) ([]int32, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(membershipTableQ)
		defer unlock()
	}
	sqlText, args, err := q.membershipSelect("DISTINCT sid", membershipFilter{groups: []string{group}, atMS: tMS, asOf: true}, " ORDER BY sid")
	if err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var out []int32
	for rows.Next() {
		var sid int32
		if err := rows.Scan(&sid); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, sid)
	}
	if err := rows.Err(); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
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
func (q *Queries) SaveMemberships(ctx context.Context, rows []*Membership) *errs.Error {
	_, err := q.saveMemberships(ctx, rows)
	return err
}

// saveMemberships is SaveMemberships returning how many rows were written.
func (q *Queries) saveMemberships(ctx context.Context, rows []*Membership) (int, *errs.Error) {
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
func (q *Queries) DelMemberships(ctx context.Context, rows []*Membership) *errs.Error {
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
		if err := item.validate(); err != nil {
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
func (q *Queries) writeMemberships(ctx context.Context, group string, plan func(map[membershipKey]membershipRow) []membershipRow) (int, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validMembershipGroup(group); err != nil {
		return 0, errs.New(core.ErrBadConfig, err)
	}
	questDB := q.isQuestDB()
	table := q.membershipTable()
	defer lockMembershipWriter(q.processLockRoot(), group)()
	if questDB {
		unlock := q.LockCompactTableRead(table)
		defer unlock()
		if err := waitForQuestWalApplied(ctx, q, table, "group="+group); err != nil {
			return 0, NewDbErr(core.ErrDbReadFail, err)
		}
	}
	rows, err := q.listMembershipRows(ctx, membershipFilter{groups: []string{group}, deleted: true})
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	stored := make(map[membershipKey]membershipRow, len(rows))
	for _, row := range rows {
		stored[row.key()] = row
	}
	writes := plan(stored)
	if len(writes) == 0 {
		return 0, nil
	}
	sort.Slice(writes, func(i, j int) bool {
		if writes[i].Sid != writes[j].Sid {
			return writes[i].Sid < writes[j].Sid
		}
		return writes[i].StartMS < writes[j].StartMS
	})
	if !questDB {
		if err := q.saveMembershipsPg(ctx, group, writes); err != nil {
			return 0, NewDbErr(core.ErrDbExecFail, err)
		}
		return len(writes), nil
	}
	first, err := q.reserveMetadataVersions(ctx, table, len(writes), time.Time{})
	if err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	var last time.Time
	for off := 0; off < len(writes); off += membershipBatch {
		batch := writes[off:min(off+membershipBatch, len(writes))]
		var values strings.Builder
		args := make([]any, 0, len(batch)*6)
		for i, row := range batch {
			last = first.Add(time.Duration(off+i) * time.Microsecond)
			if i > 0 {
				values.WriteByte(',')
			}
			p := i*6 + 1
			// Booleans are written as literals, like the other metadata tables do.
			fmt.Fprintf(&values, "($%d,$%d,$%d,$%d,$%d,$%d,%s)", p, p+1, p+2, p+3, p+4, p+5, boolLit(row.deleted))
			args = append(args, last, group, row.Sid, row.StartMS, row.EndMS, row.Weight)
		}
		if _, err := q.db.Exec(ctx, "INSERT INTO "+table+
			" (ts,grp,sid,start_ms,end_ms,weight,is_deleted) VALUES "+values.String(), args...); err != nil {
			return 0, NewDbErr(core.ErrDbExecFail, err)
		}
	}
	// The versions are written and stay written. Returning before they are readable would let the caller plan
	// the next change from the old intervals, so a timeout is an error the caller retries; the retry writes
	// nothing.
	if err := waitForQuestGroupVersionVisible(ctx, q, table, group, last); err != nil {
		return len(writes), NewDbErr(core.ErrDbReadFail, err)
	}
	return len(writes), nil
}

func (q *Queries) saveMembershipsPg(ctx context.Context, group string, rows []membershipRow) error {
	return q.inPgTx(ctx, func(tx *Queries) error {
		for _, row := range rows {
			if row.deleted {
				if _, err := tx.db.Exec(ctx, `DELETE FROM `+membershipTablePg+` WHERE grp = $1 AND sid = $2 AND start_ms = $3`,
					group, row.Sid, row.StartMS); err != nil {
					return err
				}
				continue
			}
			if _, err := tx.db.Exec(ctx, `INSERT INTO `+membershipTablePg+` (grp, sid, start_ms, end_ms, weight)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (grp, sid, start_ms) DO UPDATE SET end_ms = EXCLUDED.end_ms, weight = EXCLUDED.weight`,
				group, row.Sid, row.StartMS, row.EndMS, row.Weight); err != nil {
				return err
			}
		}
		return nil
	})
}

// waitForQuestGroupVersionVisible waits until the version written last for a group can be read back.
func waitForQuestGroupVersionVisible(ctx context.Context, q *Queries, table, group string, want time.Time) error {
	return waitForQuestTimestampVisible(ctx, q, "SELECT max(ts) FROM "+table+" WHERE grp = $1", []any{group}, want,
		func() error {
			return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=%s group=%s", table, group)
		})
}
