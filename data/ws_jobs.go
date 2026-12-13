package data

import (
	"github.com/banbox/banbot/series"
)

// WsTypes are the message types with subscribed pairs; a nil view has none.
func WsTypes(reg series.WsJobs) []string {
	if reg == nil {
		return nil
	}
	return reg.Types()
}

// WsPairs are the sids subscribed for msgType; a nil view has none.
func WsPairs(reg series.WsJobs, msgType string) []int32 {
	if reg == nil {
		return nil
	}
	return reg.Pairs(msgType)
}

// ForEachWsJob runs fn for the jobs subscribed to msgType of sid; a nil view has none.
func ForEachWsJob(reg series.WsJobs, msgType string, sid int32, fn func(series.WsJob)) {
	if reg != nil {
		reg.ForEach(msgType, sid, fn)
	}
}
