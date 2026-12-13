package fportfolio

import (
	"errors"
	"time"
)

func scheduleRound(c RebalanceConfig, grid, bar int64) (int64, error) {
	if bar <= 0 {
		return 0, errors.New("factor: positive policy base bar required")
	}
	if c.Calendar != "" {
		loc, err := time.LoadLocation(c.Timezone)
		if err != nil {
			return 0, err
		}
		t := time.UnixMilli(grid).In(loc)
		switch c.Calendar {
		case "daily":
			return int64(t.Year()*10000 + int(t.Month())*100 + t.Day()), nil
		case "weekly":
			y, w := t.ISOWeek()
			return int64(y*100 + w), nil
		case "monthly":
			return int64(t.Year()*12 + int(t.Month())), nil
		}
	}
	interval := int64(c.EveryBars) * bar
	if c.Duration != "" {
		d, e := time.ParseDuration(c.Duration)
		if e != nil {
			return 0, e
		}
		interval = d.Milliseconds()
	}
	if interval <= 0 {
		return 0, errors.New("factor: schedule below millisecond resolution")
	}
	value := grid - c.Anchor - int64(c.Phase)*bar
	round := value / interval
	if value < 0 && value%interval != 0 {
		round--
	}
	return round, nil
}

// RebalanceDue uses an absolute anchor; archive chunk starts never enter it.
func RebalanceDue(c RebalanceConfig, grid, bar, lastRound int64, hasRound bool) (bool, int64, error) {
	round, e := scheduleRound(c, grid, bar)
	return !hasRound || round > lastRound, round, e
}
