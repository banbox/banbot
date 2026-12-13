package refdata

import (
	"context"
	"math"
	"sort"
	"time"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lock"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Downloading group membership from a venue with banexg.ConstituentFetcher.
//
// A sync is incremental: membership_sync keeps, per (group, source), the time the source was asked through
// (through_ms) and the time of the last snapshot applied (snapshot_ms). The next sync asks only for what
// follows. The watermark has its own small table rather than a row of sranges: sranges is keyed by an
// instrument sid, a bar table and a timeframe, its ranges are merged, split and turned into holes by the bar
// paths and compacted on QuestDB, and none of that has a meaning for a text key (group, source) with two
// independent times.
//
// On QuestDB the watermark is written only after the membership versions of the sync can be read back, so it
// never promises intervals a reader cannot see. When that wait times out the versions stay written and the
// watermark stays where it was: the next sync asks for the same range again, finds the rows and writes nothing
// but the watermark.
//
// Sources publish membership in one of two forms (banexg.Constituents):
//
//   - Intervals are stored as they are. Intervals the source no longer lists are not removed.
//   - Snapshots (complete member lists at points in time) are turned into intervals: an instrument that is in a
//     snapshot and was not a member starts at the snapshot time; a member that is missing from a snapshot ends
//     at the time of that snapshot; a member whose weight changed ends at the snapshot time and starts again
//     there with the new weight, so the weight read at T is the one published at or before T. Nothing is
//     assumed about the time before the first snapshot, and an empty snapshot is ignored (it closes nothing).
const (
	membershipSyncTableQ  = "membership_sync_q"
	membershipSyncTablePg = "membership_sync"

	// membershipIntervalLookbackMS is how far before the watermark an interval source is asked again: the end
	// of a membership is often published days after it took effect, and saving a known interval again writes
	// nothing.
	membershipIntervalLookbackMS = int64(30 * 86_400_000)
)

// MembershipSyncState is the watermark of one group from one source.
type MembershipSyncState struct {
	Group      string
	Source     string
	ThroughMS  int64 // the source was asked for the membership up to this time
	SnapshotMS int64 // time of the newest snapshot applied; 0 for interval sources
	UpdatedMS  int64 // wall clock of the sync that wrote the state
}

// MembershipSyncResult is the outcome of SyncMembership.
type MembershipSyncResult struct {
	Group     string
	Source    string
	Snapshot  bool     // the source publishes snapshots
	SinceMS   int64    // start of the range asked for, 0 on the first sync
	ThroughMS int64    // end of the range asked for, the new watermark
	Fetched   int      // intervals, or snapshot members, the source returned
	Written   int      // interval rows written: new, closed or changed
	Unknown   []string // symbols of the source that are not in the catalog, ascending; they are not stored
}

type membershipSyncRow struct {
	MembershipSyncState
	deleted bool
}

// membershipSyncTable is the versioned table of watermarks, scoped by group.
var membershipSyncTable = storage.NewVersionedTable(storage.VersionedSpec[[2]string, membershipSyncRow]{
	Table:  membershipSyncSpec,
	Scope:  "grp",
	Select: []string{"through_ms", "snapshot_ms", "updated_ms"},
	Key:    func(r *membershipSyncRow) [2]string { return [2]string{r.Group, r.Source} },
	Args: func(r *membershipSyncRow) []any {
		return []any{r.Group, r.Source, r.ThroughMS, r.SnapshotMS, r.UpdatedMS}
	},
	Scan: func(scan func(dest ...any) error, row *membershipSyncRow) error {
		var through, snapshot, updated *int64
		if err := scan(&through, &snapshot, &updated); err != nil {
			return err
		}
		if through != nil {
			row.ThroughMS = *through
		}
		if snapshot != nil {
			row.SnapshotMS = *snapshot
		}
		if updated != nil {
			row.UpdatedMS = *updated
		}
		return nil
	},
	Deleted:    func(r *membershipSyncRow) bool { return r.deleted },
	SetDeleted: func(r *membershipSyncRow, v bool) { r.deleted = v },
})

// GetMembershipSync returns the watermark of a group from a source, nil when it was never synced.
func (q Store) GetMembershipSync(ctx context.Context, group, source string) (*MembershipSyncState, *errs.Error) {
	rows, err := membershipSyncTable.Current(ctx, q.Queries, storage.CurrentFilter{Keys: []storage.CondFn{storage.Eq("grp", group), storage.Eq("source", source)}}, "")
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	state := rows[len(rows)-1].MembershipSyncState
	state.Group, state.Source = group, source
	return &state, nil
}

// SetMembershipSync stores the watermark of a group from a source; deleted removes it, so the next sync asks
// the source for its whole history again.
//
// A watermark that cannot be read back yet is not lost: the version stays written. The error makes the caller
// retry instead of planning the next sync from the old watermark.
func (q Store) SetMembershipSync(ctx context.Context, state *MembershipSyncState, deleted bool) *errs.Error {
	if state == nil || state.Source == "" {
		return errs.NewMsg(core.ErrBadConfig, "membership sync state needs a group and a source")
	}
	if err := validMembershipGroup(state.Group); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	_, err := membershipSyncTable.Save(ctx, q.Queries, state.Group, []membershipSyncRow{{MembershipSyncState: *state, deleted: deleted}})
	return err
}

// SyncMembership downloads the membership of group from a venue with banexg.ConstituentFetcher and stores it,
// continuing from the watermark of (group, venue). catalog resolves the venue's symbols to sids: instruments
// that are not in it are reported in Unknown and not stored, so sync the venue's instruments (delisted ones
// included) first. nowMS is the time to sync through. A venue without the capability returns
// errs.CodeNotSupport.
func SyncMembership(ctx context.Context, q *storage.Queries, exchange banexg.BanExchange, catalog *ormCatalog.Catalog, group string, nowMS int64) (*MembershipSyncResult, *errs.Error) {
	fetcher, err := exgvenue.Require[banexg.ConstituentFetcher](exchange)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "sync membership of %s: an instrument catalog is required", group)
	}
	return syncMembership(ctx, q, fetcher, exgvenue.VenueID(exchange), func(symbol string) int32 {
		if ins, err := catalog.ResolveExchange(exchange, symbol); err == nil && ins != nil {
			return ins.ID
		}
		return 0
	}, group, nowMS)
}

func syncMembership(ctx context.Context, q *storage.Queries, fetcher banexg.ConstituentFetcher, source string,
	resolve func(symbol string) int32, group string, nowMS int64) (*MembershipSyncResult, *errs.Error) {
	if err := validMembershipGroup(group); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	if source == "" || nowMS <= 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "sync membership of %s: a source and a time are required", group)
	}
	// One sync per group of this storage inside the process.
	defer storage.Attached[membershipSyncLocks](q.Store).Lock(group)()

	// An earlier sync may have written a watermark that was not applied when it returned.
	release, waitErr := q.Backend().BeginWrite(ctx, q, membershipSyncSpec, "group="+group)
	if waitErr != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, waitErr)
	}
	release()
	state, err := On(q).GetMembershipSync(ctx, group, source)
	if err != nil {
		return nil, err
	}
	res := &MembershipSyncResult{Group: group, Source: source, ThroughMS: nowMS}
	next := &MembershipSyncState{Group: group, Source: source, ThroughMS: nowMS}
	if state != nil {
		next.SnapshotMS = state.SnapshotMS
		// An interval source is asked again from a while before the watermark: intervals that were open then
		// are returned with their end, also when the source published the end late. A snapshot source is
		// asked for the snapshots after the last one applied.
		res.SinceMS = max(state.ThroughMS-membershipIntervalLookbackMS, 0)
		if state.SnapshotMS > 0 {
			res.SinceMS = state.SnapshotMS + 1
		}
		if res.SinceMS > nowMS {
			return res, nil
		}
	}
	cons, err := fetcher.FetchConstituents(group, res.SinceMS, nowMS, nil)
	if err != nil {
		return nil, err
	}
	unknown := make(map[string]bool)
	sidOf := func(symbol string) int32 {
		sid := resolve(symbol)
		if sid <= 0 && symbol != "" {
			unknown[symbol] = true
		}
		return sid
	}
	var writes []*Membership
	if cons != nil && (cons.Snapshot || len(cons.Snapshots) > 0) {
		res.Snapshot = true
		stored, err := On(q).readMemberships(ctx, membershipFilter{groups: []string{group}})
		if err != nil {
			return nil, err
		}
		snaps := make([]membershipSnapshot, 0, len(cons.Snapshots))
		for _, snap := range cons.Snapshots {
			if snap == nil || snap.Time <= next.SnapshotMS || snap.Time > nowMS {
				continue
			}
			item := membershipSnapshot{timeMS: snap.Time, weights: make(map[int32]float64, len(snap.Members))}
			for _, member := range snap.Members {
				if member == nil {
					continue
				}
				res.Fetched++
				if sid := sidOf(member.Symbol); sid > 0 {
					item.weights[sid] = cleanWeight(member.Weight)
				}
			}
			snaps = append(snaps, item)
		}
		writes, next.SnapshotMS = membershipFromSnapshots(group, stored, snaps, next.SnapshotMS)
	} else if cons != nil {
		for _, member := range cons.Intervals {
			if member == nil {
				continue
			}
			res.Fetched++
			sid := sidOf(member.Symbol)
			row := &Membership{Group: group, Sid: sid, StartMS: max(member.Start, 0), EndMS: max(member.End, 0), Weight: cleanWeight(member.Weight)}
			if sid > 0 && row.Validate() == nil {
				writes = append(writes, row)
			}
		}
	}
	for symbol := range unknown {
		res.Unknown = append(res.Unknown, symbol)
	}
	sort.Strings(res.Unknown)
	written, err := On(q).saveMemberships(ctx, writes)
	res.Written = written
	if err != nil {
		return res, err
	}
	next.UpdatedMS = time.Now().UnixMilli()
	if err := On(q).SetMembershipSync(ctx, next, false); err != nil {
		return res, err
	}
	return res, nil
}

// cleanWeight maps a weight a source could not state (negative, NaN, infinite) to 0, "no weight".
func cleanWeight(w float64) float64 {
	if !(w >= 0) || math.IsInf(w, 0) {
		return 0
	}
	return w
}

// membershipSnapshot is a complete member list (sid -> weight) at a time.
type membershipSnapshot struct {
	timeMS  int64
	weights map[int32]float64
}

// membershipFromSnapshots turns snapshots into the interval rows to save, given the stored intervals of the
// group. Snapshots at or before afterMS and empty snapshots are ignored. It returns the rows (new intervals and
// stored intervals that get an end) and the time of the newest snapshot applied (afterMS when none).
func membershipFromSnapshots(group string, stored []*Membership, snaps []membershipSnapshot, afterMS int64) ([]*Membership, int64) {
	open := make(map[int32]*Membership)
	for _, row := range stored {
		if row != nil && row.EndMS == 0 {
			if cur := open[row.Sid]; cur == nil || row.StartMS > cur.StartMS {
				cp := *row
				open[row.Sid] = &cp
			}
		}
	}
	sort.SliceStable(snaps, func(i, j int) bool { return snaps[i].timeMS < snaps[j].timeMS })
	changed := make(map[membershipKey]*Membership)
	touch := func(row *Membership) { changed[row.key()] = row }
	for _, snap := range snaps {
		if snap.timeMS <= afterMS || len(snap.weights) == 0 {
			continue
		}
		afterMS = snap.timeMS
		for sid, cur := range open {
			// An interval that starts at or after the snapshot is not judged by it.
			if _, in := snap.weights[sid]; !in && cur.StartMS < snap.timeMS {
				cur.EndMS = snap.timeMS
				touch(cur)
				delete(open, sid)
			}
		}
		for sid, weight := range snap.weights {
			cur := open[sid]
			if cur != nil && (cur.Weight == weight || cur.StartMS >= snap.timeMS) {
				continue
			}
			if cur != nil {
				cur.EndMS = snap.timeMS
				touch(cur)
			}
			row := &Membership{Group: group, Sid: sid, StartMS: snap.timeMS, Weight: weight}
			open[sid] = row
			touch(row)
		}
	}
	out := make([]*Membership, 0, len(changed))
	for _, row := range changed {
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Sid != out[j].Sid {
			return out[i].Sid < out[j].Sid
		}
		return out[i].StartMS < out[j].StartMS
	})
	return out, afterMS
}

// membershipSyncLocks serializes the syncs of one membership group inside the process.
type membershipSyncLocks struct{ lock.KeyedMutex[string] }
