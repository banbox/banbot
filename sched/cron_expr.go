package sched

import (
	"time"

	"github.com/banbox/cron/v3"
)

func NewCronScheduler(exp string) (cron.Schedule, error) {
	return NewCronSchedulerWithLocation(exp, time.UTC)
}

// NewCronSchedulerWithLocation parses a cron expression against an explicit
// location. Runtime-owned callers should use this form so schedule alignment
// does not depend on process-wide display settings.
func NewCronSchedulerWithLocation(exp string, location *time.Location) (cron.Schedule, error) {
	if location == nil {
		location = time.UTC
	}
	parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	return parser.Parse(exp, location)
}

func CronAlign(scd cron.Schedule, stamp time.Time) time.Time {
	var endTime = stamp
	for i := 0; i < 5; i++ {
		endTime = scd.Next(endTime)
	}
	curTime := stamp.Add(-endTime.Sub(stamp))
	var prev = curTime
	for curTime.Before(stamp) || curTime.Equal(stamp) {
		prev = curTime
		curTime = scd.Next(curTime)
	}
	return prev
}
