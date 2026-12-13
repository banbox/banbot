package replay

import (
	"sort"

	"github.com/banbox/banbot/orm"
)

func mergeMemRanges(items []orm.MSRange) []orm.MSRange {
	if len(items) == 0 {
		return nil
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Start < items[j].Start })
	out := []orm.MSRange{items[0]}
	for _, cur := range items[1:] {
		last := &out[len(out)-1]
		if cur.Start <= last.Stop {
			if cur.Stop > last.Stop {
				last.Stop = cur.Stop
			}
			continue
		}
		out = append(out, cur)
	}
	return out
}
