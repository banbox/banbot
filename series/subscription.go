// Package series is the contract layer between the data layer and the strategy
// runtime: the subscription vocabulary (DataSub, stream keys, fundamentals
// demands) and the small ports data uses to reach the strategy state without
// importing the strat package. It sits next to the orm models and imports
// nothing above them.
package series

import (
	"github.com/banbox/banbot/orm"
)

// DataSub is one data subscription of a strategy job: a series source of one
// instrument at one timeframe, with its fields and warm-up depth.
type DataSub = orm.Subscription

// DataSubKey is the stream key of (source, instrument, timeframe).
func DataSubKey(source string, sid int32, tf string) string {
	return (orm.StreamKey{Source: source, SID: sid, TimeFrame: tf}).String()
}

// ParseDataSubKey is the inverse of DataSubKey.
func ParseDataSubKey(key string) (string, int32, string, bool) {
	parsed, ok := orm.ParseStreamKey(key)
	return parsed.Source, parsed.SID, parsed.TimeFrame, ok
}
