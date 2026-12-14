package spider

import (
	"encoding/json"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banexg"
)

// Frame kinds of the spider stream (banio.Topic.Kind / banio.FrameHeader.Kind). The names are the stream names a
// bot subscribes with (and the SeriesMsg.Stream of what it receives).
const (
	KindOHLCV  uint8 = 1 // closed bars of the spider's own timeframe, written to the database before they are sent
	KindUOHLCV uint8 = 2 // updates of the bar that is still open
	KindPrice  uint8 = 3 // last / mark prices of a market
	KindTrade  uint8 = 4
	KindDepth  uint8 = 5
)

// KindOf maps a stream name to its frame kind.
func KindOf(stream string) (uint8, bool) {
	switch stream {
	case "ohlcv":
		return KindOHLCV, true
	case core.WsSubKLine:
		return KindUOHLCV, true
	case "price":
		return KindPrice, true
	case core.WsSubTrade:
		return KindTrade, true
	case core.WsSubDepth:
		return KindDepth, true
	}
	return 0, false
}

// KindName is the stream name of a frame kind ("" = unknown kind).
func KindName(kind uint8) string {
	switch kind {
	case KindOHLCV:
		return "ohlcv"
	case KindUOHLCV:
		return core.WsSubKLine
	case KindPrice:
		return "price"
	case KindTrade:
		return core.WsSubTrade
	case KindDepth:
		return core.WsSubDepth
	}
	return ""
}

// seriesRowFlags are the per-row flag bits of a series body.
const (
	rowClosed    = 1 << 0
	rowWarmUp    = 1 << 1
	rowOwnSid    = 1 << 2
	rowOwnSource = 1 << 3
	rowOwnTF     = 1 << 4
)

// EncodeSeries appends the body of a series frame: the rows of one message. The Source, TimeFrame and Sid of the
// first row are the defaults of the batch, so a row only spells them when it differs. Values are written as
// (field id, typed value) pairs: field names are negotiated once per connection (field gives the id of a name),
// and the value tags keep int64, float64, string, bool and NULL apart exactly. The runtime only fields of a row
// (Ins, Adj) are not sent: the receiver attaches its own instrument.
func EncodeSeries(e *banio.Enc, field func(string) uint32, rows []*orm.DataSeries) error {
	e.Uvarint(uint64(len(rows)))
	if len(rows) == 0 {
		return nil
	}
	first := rows[0]
	e.Str(first.Source)
	e.Str(first.TimeFrame)
	e.Varint(int64(first.Sid))
	for _, row := range rows {
		var flags byte
		if row.Closed {
			flags |= rowClosed
		}
		if row.IsWarmUp {
			flags |= rowWarmUp
		}
		if row.Sid != first.Sid {
			flags |= rowOwnSid
		}
		if row.Source != first.Source {
			flags |= rowOwnSource
		}
		if row.TimeFrame != first.TimeFrame {
			flags |= rowOwnTF
		}
		e.U8(flags)
		if flags&rowOwnSid != 0 {
			e.Varint(int64(row.Sid))
		}
		if flags&rowOwnSource != 0 {
			e.Str(row.Source)
		}
		if flags&rowOwnTF != 0 {
			e.Str(row.TimeFrame)
		}
		e.Varint(row.TimeMS)
		e.Varint(row.EndMS - row.TimeMS)
		e.Uvarint(uint64(len(row.Values)))
		for name, val := range row.Values {
			e.Uvarint(uint64(field(name)))
			if err := e.AppendValue(val); err != nil {
				return fmt.Errorf("series field %q: %w", name, err)
			}
		}
	}
	return nil
}

// DecodeSeries reads the body of a series frame. fields maps field ids to names; ins, when not nil, is attached
// to every row.
func DecodeSeries(body []byte, fields []string, ins *orm.Instrument) ([]*orm.DataSeries, error) {
	d := banio.NewDec(body)
	n := d.Count(4)
	if n == 0 {
		return nil, d.Err()
	}
	source, tf, sid := d.Str(), d.Str(), int32(d.Varint())
	slab := make([]orm.DataSeries, n)
	rows := make([]*orm.DataSeries, n)
	for i := range slab {
		row := &slab[i]
		flags := d.U8()
		row.Closed, row.IsWarmUp = flags&rowClosed != 0, flags&rowWarmUp != 0
		row.Sid, row.Source, row.TimeFrame = sid, source, tf
		if flags&rowOwnSid != 0 {
			row.Sid = int32(d.Varint())
		}
		if flags&rowOwnSource != 0 {
			row.Source = d.Str()
		}
		if flags&rowOwnTF != 0 {
			row.TimeFrame = d.Str()
		}
		row.TimeMS = d.Varint()
		row.EndMS = row.TimeMS + d.Varint()
		nv := d.Count(2)
		row.Values = make(map[string]any, nv)
		for range nv {
			id := d.Uvarint()
			val := d.Value()
			if d.Err() != nil {
				break
			}
			if id >= uint64(len(fields)) {
				return nil, fmt.Errorf("series field id %d outside the field table of %d", id, len(fields))
			}
			row.Values[fields[id]] = val
		}
		row.Ins = ins
		rows[i] = row
		if d.Err() != nil {
			return nil, d.Err()
		}
	}
	return rows, d.Err()
}

// EncodePrices appends the body of a price frame: (symbol, price) pairs.
func EncodePrices(e *banio.Enc, prices map[string]float64) {
	e.Uvarint(uint64(len(prices)))
	for sym, price := range prices {
		e.Str(sym)
		e.F64(price)
	}
}

// DecodePrices reads the body of a price frame.
func DecodePrices(body []byte) (map[string]float64, error) {
	d := banio.NewDec(body)
	n := d.Count(9)
	out := make(map[string]float64, n)
	for range n {
		sym := d.Str()
		out[sym] = d.F64()
	}
	return out, d.Err()
}

const (
	tradeFee  = 1 << 0
	tradeInfo = 1 << 1
)

// EncodeTrades appends the body of a trade frame. Fee and Info, which most trades do not carry, travel as JSON.
func EncodeTrades(e *banio.Enc, trades []*banexg.Trade) error {
	e.Uvarint(uint64(len(trades)))
	for _, t := range trades {
		e.Str(t.ID)
		e.Str(t.Symbol)
		e.Str(t.Side)
		e.Str(t.Type)
		e.F64(t.Amount)
		e.F64(t.Price)
		e.F64(t.Cost)
		e.Str(t.Order)
		e.Varint(t.Timestamp)
		maker := byte(0)
		if t.Maker {
			maker = 1
		}
		var flags byte
		if t.Fee != nil {
			flags |= tradeFee
		}
		if t.Info != nil {
			flags |= tradeInfo
		}
		e.U8(maker | flags<<1)
		if t.Fee != nil {
			text, err := json.Marshal(t.Fee)
			if err != nil {
				return err
			}
			e.Raw(text)
		}
		if t.Info != nil {
			text, err := json.Marshal(t.Info)
			if err != nil {
				return err
			}
			e.Raw(text)
		}
	}
	return nil
}

// DecodeTrades reads the body of a trade frame.
func DecodeTrades(body []byte) ([]*banexg.Trade, error) {
	d := banio.NewDec(body)
	n := d.Count(12)
	out := make([]*banexg.Trade, 0, n)
	for range n {
		t := &banexg.Trade{ID: d.Str(), Symbol: d.Str(), Side: d.Str(), Type: d.Str()}
		t.Amount, t.Price, t.Cost = d.F64(), d.F64(), d.F64()
		t.Order = d.Str()
		t.Timestamp = d.Varint()
		bits := d.U8()
		t.Maker = bits&1 != 0
		if bits>>1&tradeFee != 0 {
			t.Fee = &banexg.Fee{}
			if err := json.Unmarshal(d.Raw(), t.Fee); err != nil && d.Err() == nil {
				return nil, err
			}
		}
		if bits>>1&tradeInfo != 0 {
			t.Info = &banexg.Info{}
			if err := json.Unmarshal(d.Raw(), t.Info); err != nil && d.Err() == nil {
				return nil, err
			}
		}
		if d.Err() != nil {
			return nil, d.Err()
		}
		out = append(out, t)
	}
	return out, d.Err()
}

func encodeBookSide(e *banio.Enc, side *banexg.OdBookSide) {
	if side == nil {
		e.U8(0)
		return
	}
	side.Lock.Lock()
	defer side.Lock.Unlock()
	e.U8(1)
	if side.IsBuy {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.Varint(int64(side.Depth))
	e.Uvarint(uint64(len(side.Price)))
	for _, v := range side.Price {
		e.F64(v)
	}
	e.Uvarint(uint64(len(side.Size)))
	for _, v := range side.Size {
		e.F64(v)
	}
}

func decodeBookSide(d *banio.Dec) *banexg.OdBookSide {
	if d.U8() == 0 {
		return nil
	}
	side := &banexg.OdBookSide{IsBuy: d.U8() == 1, Depth: int(d.Varint())}
	side.Price = make([]float64, d.Count(8))
	for i := range side.Price {
		side.Price[i] = d.F64()
	}
	side.Size = make([]float64, d.Count(8))
	for i := range side.Size {
		side.Size[i] = d.F64()
	}
	return side
}

// EncodeBook appends the body of a depth frame. The binance diff buffer (OrderBook.Cache) is spider internal and
// not sent.
func EncodeBook(e *banio.Enc, book *banexg.OrderBook) {
	e.Str(book.Symbol)
	e.Varint(book.TimeStamp)
	e.Varint(book.Nonce)
	e.Varint(int64(book.Limit))
	encodeBookSide(e, book.Asks)
	encodeBookSide(e, book.Bids)
}

// DecodeBook reads the body of a depth frame.
func DecodeBook(body []byte) (*banexg.OrderBook, error) {
	d := banio.NewDec(body)
	book := &banexg.OrderBook{Symbol: d.Str(), TimeStamp: d.Varint(), Nonce: d.Varint(), Limit: int(d.Varint())}
	book.Asks = decodeBookSide(d)
	book.Bids = decodeBookSide(d)
	if d.Err() != nil {
		return nil, d.Err()
	}
	return book, nil
}

// publish sends a frame of the topic to the subscribed clients; build encodes its body and is only called when a
// client subscribed. The frame is dropped when the spider has no server.
func (s *LiveSpider) publish(t banio.Topic, h banio.FrameHeader, build func(e *banio.Enc) error) error {
	if s == nil || s.ServerIO == nil {
		return nil
	}
	id, market := s.WireTopic(t)
	if !s.WireWanted(id) {
		return nil
	}
	h.Kind, h.Topic, h.Market = t.Kind, id, market
	e := banio.Enc{B: make([]byte, 0, 256)}
	if err := build(&e); err != nil {
		return err
	}
	s.BroadcastFrame(h, e.B)
	return nil
}

// PublishSeries sends the rows of an instrument to the clients subscribed to the topic.
func (s *LiveSpider) PublishSeries(t banio.Topic, sid int32, tfSecs, interval int, rows []*orm.DataSeries) error {
	return s.publish(t, banio.FrameHeader{Sid: sid, TFSecs: uint32(tfSecs), Interval: uint32(interval)},
		func(e *banio.Enc) error { return EncodeSeries(e, s.WireField, rows) })
}
