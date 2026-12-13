package ormtest

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// memFakeSource is a banexg.ConstituentFetcher over fixed data that records the ranges it is asked for.
type MemFakeSource struct {
	Snapshot  bool
	Snaps     []*banexg.GroupSnapshot
	Intervals []*banexg.GroupMember
	Calls     [][2]int64
	err       *errs.Error
}

func MemSnap(timeMS int64, pairs ...any) *banexg.GroupSnapshot {
	snap := &banexg.GroupSnapshot{Time: timeMS}
	for i := 0; i < len(pairs); i += 2 {
		snap.Members = append(snap.Members, &banexg.GroupMember{Symbol: pairs[i].(string), Weight: pairs[i+1].(float64)})
	}
	return snap
}

func (s *MemFakeSource) FetchGroups(string, map[string]interface{}) ([]*banexg.GroupInfo, *errs.Error) {
	return nil, nil
}

func (s *MemFakeSource) FetchConstituents(group string, since, until int64, _ map[string]interface{}) (*banexg.Constituents, *errs.Error) {
	s.Calls = append(s.Calls, [2]int64{since, until})
	if s.err != nil {
		return nil, s.err
	}
	res := &banexg.Constituents{Group: group, Snapshot: s.Snapshot}
	for _, snap := range s.Snaps {
		if snap.Time >= since && snap.Time <= until {
			res.Snapshots = append(res.Snapshots, snap)
		}
	}
	for _, item := range s.Intervals {
		if item.Start <= until && (item.End == 0 || item.End >= since) {
			res.Intervals = append(res.Intervals, item)
		}
	}
	return res, nil
}
