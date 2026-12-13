package fstore

import (
	"github.com/banbox/banbot/orm"
)

func testRecord(sid int32, event int64, values map[string]any) VersionRecord {
	series := orm.DataSeries{Source: "prices", Sid: sid, TimeMS: event - 1, EndMS: event, Closed: true, TimeFrame: "1h", Values: values}
	return VersionRecord{Series: series, EventTime: series.EndMS, Revision: 1, AvailableAt: event, IngestedAt: event, SourceVersion: "prices-v1"}
}
