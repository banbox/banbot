package live

import (
	"testing"

	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/banio"
)

// seriesFrame builds the frame the spider would send for rows of one pair.
func seriesFrame(t testing.TB, kind uint8, venue, market, symbol string, sid int32, tfSecs, interval int, rows []*orm.DataSeries) banio.Frame {
	t.Helper()
	var names []string
	ids := map[string]uint32{}
	field := func(name string) uint32 {
		id, ok := ids[name]
		if !ok {
			id = uint32(len(names))
			ids[name] = id
			names = append(names, name)
		}
		return id
	}
	var e banio.Enc
	if err := spider.EncodeSeries(&e, field, rows); err != nil {
		t.Fatal(err)
	}
	return banio.Frame{
		Header: banio.FrameHeader{Kind: kind, Sid: sid, TFSecs: uint32(tfSecs), Interval: uint32(interval)},
		Topic:  &banio.TopicInfo{Topic: banio.Topic{Kind: kind, Venue: venue, Market: market, Symbol: symbol}},
		Body:   e.B,
		Fields: names,
	}
}
