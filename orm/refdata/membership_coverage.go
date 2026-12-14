package refdata

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// MembershipCoverage is what is stored for one group, aggregated by the database.
type MembershipCoverage struct {
	Group string
	// Intervals is the number of stored membership intervals; Current those still open (end 0).
	Intervals, Current int64
	// MinStartMS is the earliest interval start (0 = a member from before the history of the source) and
	// MaxEndMS the latest end of a closed interval (0 when every interval is open).
	MinStartMS, MaxEndMS int64
	// ThroughMS and SnapshotMS are the newest synchronisation watermarks of the group over all its sources
	// (0 = never synchronised).
	ThroughMS, SnapshotMS int64
}

// MembershipCoverages returns one aggregate row per group that has stored members, ascending by group. The
// aggregation (count, min, max per group) runs in the database over the current version of every interval, on
// both backends, so no interval is read into the process.
func (q Store) MembershipCoverages(ctx context.Context) ([]MembershipCoverage, *errs.Error) {
	rows, done, err := q.selectMembership(ctx,
		"grp, count(*), sum(CASE WHEN end_ms = 0 THEN 1 ELSE 0 END), min(start_ms), max(end_ms)",
		membershipFilter{}, " GROUP BY grp ORDER BY grp")
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	var out []MembershipCoverage
	for rows.Next() {
		var c MembershipCoverage
		var current, minStart, maxEnd *int64
		if err := rows.Scan(&c.Group, &c.Intervals, &current, &minStart, &maxEnd); err != nil {
			done()
			return nil, storage.NewDbErr(core.ErrDbReadFail, err)
		}
		c.Current, c.MinStartMS, c.MaxEndMS = deref(current), deref(minStart), deref(maxEnd)
		out = append(out, c)
	}
	err = rows.Err()
	done()
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return out, q.fillSyncWatermarks(ctx, out)
}

// fillSyncWatermarks adds the newest watermark of each group from the sync table, aggregated the same way.
func (q Store) fillSyncWatermarks(ctx context.Context, cov []MembershipCoverage) *errs.Error {
	if len(cov) == 0 {
		return nil
	}
	b := q.Backend()
	unlock, err := b.ReadLock(ctx, b.Table(membershipSyncSpec))
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer unlock()
	sqlText, args := b.SelectCurrent(membershipSyncSpec, []string{"grp, max(through_ms), max(snapshot_ms)"}, storage.CurrentFilter{}, " GROUP BY grp ORDER BY grp")
	rows, err := q.DB.Query(ctx, sqlText, args...)
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	at := make(map[string]int, len(cov))
	for i := range cov {
		at[cov[i].Group] = i
	}
	for rows.Next() {
		var group string
		var through, snapshot *int64
		if err := rows.Scan(&group, &through, &snapshot); err != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err)
		}
		if i, ok := at[group]; ok {
			cov[i].ThroughMS, cov[i].SnapshotMS = deref(through), deref(snapshot)
		}
	}
	if err := rows.Err(); err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return nil
}

func deref(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}
