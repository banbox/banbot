package base

import (
	"reflect"
	"strconv"

	"github.com/banbox/banbot/data"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/wshub"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
	"github.com/google/jsonschema-go/jsonschema"
)

// SeriesUpdate is the payload of the series topic: the complete DataSeries rows of one update,
// including custom fields, the time frame in seconds and the push interval in seconds.
type SeriesUpdate struct {
	Series []*orm.DataSeries `json:"series"`
	Secs   int               `json:"secs"`
	Upd    int               `json:"upd"`
}

// SeriesTopic is the topic of live series updates; clients subscribe per instrument.
var SeriesTopic = wshub.Topic[SeriesUpdate]{Name: "series", Doc: "Rows of a subscribed instrument's series as they update.",
	Types: map[reflect.Type]*jsonschema.Schema{reflect.TypeFor[orm.DataSeries](): seriesRowSchema()}}

// seriesRowSchema documents a DataSeries row of a push: the instrument and adjustment metadata that
// also travel with it are omitted from the generated type; Values keeps every custom field.
func seriesRowSchema() *jsonschema.Schema {
	str, num, flag := &jsonschema.Schema{Type: "string"}, &jsonschema.Schema{Type: "integer"}, &jsonschema.Schema{Type: "boolean"}
	return &jsonschema.Schema{Type: "object",
		Properties: map[string]*jsonschema.Schema{"Source": str, "Sid": num, "TimeMS": num, "EndMS": num, "TimeFrame": str,
			"Closed": flag, "IsWarmUp": flag, "Values": {Type: "object", AdditionalProperties: &jsonschema.Schema{}}},
		Required: []string{"Source", "Sid", "TimeMS", "EndMS", "TimeFrame", "Closed", "IsWarmUp", "Values"}}
}

// WsHub serves the series WebSocket of one API server: a wshub.Hub keyed by instrument sid.
// Publish never blocks (see wshub), so monitoring cannot hold up the trading event loop.
type WsHub struct {
	deps *data.RuntimeDeps
	hub  *wshub.Hub[int32]
}

func NewWsHub(deps *data.RuntimeDeps) *WsHub {
	return &WsHub{deps: deps, hub: wshub.New[int32](wshub.Options{})}
}

func (h *WsHub) Close() { h.hub.Close() }
func (h *WsHub) Join()  { h.hub.Join() }

// Publish retains the complete DataSeries payload, including custom fields. The frame is built once
// and offered to each subscriber's own queue; a client that cannot keep up misses updates and
// reloads history through the HTTP series endpoint.
func (h *WsHub) Publish(msg *dataspider.SeriesMsg) {
	if msg == nil || len(msg.Rows) == 0 {
		return
	}
	sid := msg.Rows[0].Sid
	if !h.hub.Subscribed(sid) {
		return
	}
	rows, err := utils.Marshal(msg.Rows)
	if err != nil {
		return
	}
	payload := make([]byte, 0, len(rows)+48)
	payload = append(payload, `{"series":`...)
	payload = append(payload, rows...)
	payload = append(payload, `,"secs":`...)
	payload = strconv.AppendInt(payload, int64(msg.TFSecs), 10)
	payload = append(payload, `,"upd":`...)
	payload = strconv.AppendInt(payload, int64(msg.Interval), 10)
	payload = append(payload, '}')
	h.hub.Publish(sid, SeriesTopic.FrameRaw(payload))
}

func (h *WsHub) parseSymbol(ref InstrumentRef) (*orm.Instrument, *errs.Error) {
	if h.deps == nil || h.deps.Symbols == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "runtime symbol state is required")
	}
	return ResolveInstrument(h.deps.Symbols, ref)
}

// WsTopics describes the series socket topics for the generated TypeScript types.
func WsTopics() []wshub.Desc { return []wshub.Desc{SeriesTopic.Desc(), ErrorTopic.Desc()} }
