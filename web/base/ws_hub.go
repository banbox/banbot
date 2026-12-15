package base

import (
	"reflect"
	"strconv"
	"sync"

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
//
// A server that runs several account runtimes feeds one hub from all of them: each instrument is streamed by the
// first source that publishes it (PublishFrom), so a market shared by two accounts is not pushed twice, and a
// subscription resolves its symbol against every attached runtime in turn.
type WsHub struct {
	deps   *data.RuntimeDeps
	hub    *wshub.Hub[int32]
	mu     sync.RWMutex
	others []*data.RuntimeDeps
	owner  sync.Map // sid -> source name of the runtime streaming it
}

func NewWsHub(deps *data.RuntimeDeps) *WsHub {
	return &WsHub{deps: deps, hub: wshub.New[int32](wshub.Options{})}
}

// AddDeps lets subscriptions also resolve instruments of another account runtime.
func (h *WsHub) AddDeps(deps *data.RuntimeDeps) {
	if deps == nil {
		return
	}
	h.mu.Lock()
	h.others = append(h.others, deps)
	h.mu.Unlock()
}

// PublishFrom is Publish for one of several sources: the instrument is streamed by the first source that
// publishes it and later publications of the same instrument from other sources are dropped.
func (h *WsHub) PublishFrom(source string, msg *dataspider.SeriesMsg) {
	if msg == nil || len(msg.Rows) == 0 || !h.hub.Subscribed(msg.Rows[0].Sid) {
		return
	}
	if owner, _ := h.owner.LoadOrStore(msg.Rows[0].Sid, source); owner != source {
		return
	}
	h.Publish(msg)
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
	ins, err := ResolveInstrument(h.deps.Symbols, ref)
	if err == nil {
		return ins, nil
	}
	h.mu.RLock()
	others := h.others
	h.mu.RUnlock()
	for _, deps := range others {
		if deps.Symbols == nil {
			continue
		}
		if ins, otherErr := ResolveInstrument(deps.Symbols, ref); otherErr == nil {
			return ins, nil
		}
	}
	return nil, err
}

// WsTopics describes the series socket topics for the generated TypeScript types.
func WsTopics() []wshub.Desc { return []wshub.Desc{SeriesTopic.Desc(), ErrorTopic.Desc()} }
