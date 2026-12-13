package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
)

// ParseTimeRange parses time range string in format "YYYYMMDD-YYYYMMDD"
func ParseTimeRange(timeRange string) (int64, int64, error) {
	return parseTimeRange(timeRange, time.UTC)
}

func parseTimeRange(timeRange string, location *time.Location) (int64, int64, error) {
	separator := "-"
	if strings.Contains(timeRange, "..") {
		separator = ".."
	}
	parts := strings.Split(timeRange, separator)
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid time range format: %s", timeRange)
	}
	startMS, err := btime.ParseTimeMSInLocation(parts[0], location)
	if err != nil {
		return 0, 0, err
	}
	stopMS, err := btime.ParseTimeMSInLocation(parts[1], location)
	return startMS, stopMS, err
}
