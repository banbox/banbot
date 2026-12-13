package ormtest

import (
	"github.com/banbox/banexg"
)

const MemDay = int64(86_400_000)

func MemSyncSource() (*MemFakeSource, func(string) int32) {
	src := &MemFakeSource{Snapshot: true, Snaps: []*banexg.GroupSnapshot{
		MemSnap(100*MemDay, "A", 0.5, "B", 0.5),
		MemSnap(130*MemDay, "A", 0.5, "C", 0.5),
	}}
	sids := map[string]int32{"A": 1, "B": 2, "C": 3, "D": 4}
	return src, func(symbol string) int32 { return sids[symbol] }
}
