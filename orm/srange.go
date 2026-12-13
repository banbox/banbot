package orm

import (
	"sort"
)

type MSRange struct {
	Start int64
	Stop  int64
}

func MergeMSRanges(ranges []MSRange) []MSRange {
	if len(ranges) == 0 {
		return nil
	}
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].Start != ranges[j].Start {
			return ranges[i].Start < ranges[j].Start
		}
		return ranges[i].Stop < ranges[j].Stop
	})
	out := make([]MSRange, 0, len(ranges))
	cur := ranges[0]
	for _, r := range ranges[1:] {
		if r.Stop <= r.Start {
			continue
		}
		if r.Start <= cur.Stop {
			if r.Stop > cur.Stop {
				cur.Stop = r.Stop
			}
			continue
		}
		out = append(out, cur)
		cur = r
	}
	out = append(out, cur)
	return out
}

func SubtractMSRanges(target MSRange, covered []MSRange) []MSRange {
	if target.Stop <= target.Start {
		return nil
	}
	if len(covered) == 0 {
		return []MSRange{target}
	}
	covered = MergeMSRanges(covered)
	out := make([]MSRange, 0, 4)
	cur := target.Start
	for _, c := range covered {
		if c.Stop <= cur {
			continue
		}
		if c.Start >= target.Stop {
			break
		}
		if c.Start > cur {
			out = append(out, MSRange{Start: cur, Stop: min(c.Start, target.Stop)})
		}
		cur = max(cur, c.Stop)
		if cur >= target.Stop {
			break
		}
	}
	if cur < target.Stop {
		out = append(out, MSRange{Start: cur, Stop: target.Stop})
	}
	return out
}
