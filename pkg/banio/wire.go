package banio

import (
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The wire plane carries typed, ordered, binary messages next to the string-action messages of BanConn. Every
// wire message is one IOMsg with Action WireAction whose payload starts with a type byte:
//
//	'H' hello       client -> server  {version u16}
//	'A' ack         server -> client  {version u16}
//	'E' error       server -> client  {code u8, text}; the server closes the connection after a version error
//	'S' subscribe   client -> server  {n, topic*}; answered by 'T'
//	'U' unsubscribe client -> server  {n, topic*}
//	'T' topics      server -> client  {markets: n*{id u16, venue, market}; topics: n*{id u32, kind u8, market u16, symbol}}
//	'D' fields      server -> client  {from, n, name*}: the names of the field ids [from, from+n)
//	'F' frame       server -> client  fixed FrameHeader + kind specific body
//
// A subscription names topics once (kind, venue, market, symbol); the server answers with the integer ids every
// frame of the topic is addressed by, and the field ids rows refer to are sent as an append-only table before the
// first frame that uses them. Wire messages are handled inline by the read loop of the connection, so the order
// of the frames on the socket is the order of their delivery.
const (
	WireAction = "wire"
	// WireVersion is the version of the wire plane. Peers of another version refuse each other (see 'H').
	WireVersion uint16 = 1

	wireHello   byte = 'H'
	wireAck     byte = 'A'
	wireError   byte = 'E'
	wireSub     byte = 'S'
	wireUnsub   byte = 'U'
	wireTopics  byte = 'T'
	wireFields  byte = 'D'
	wireFrame   byte = 'F'
	wireErrVer  byte = 1
	wireErrOrd  byte = 2
	wireErrSize byte = 3

	// FrameHeaderSize is the size of the fixed frame header (the type byte included).
	FrameHeaderSize = 24
	// wirePlainMax is the size under which a wire message is sent uncompressed: zlib costs more than it saves.
	wirePlainMax = 1024
)

var (
	// wireQueueSize bounds the frames queued for one connection; a connection that cannot keep up loses the newest
	// frames (counted and logged), never the order of the ones it gets.
	wireQueueSize = 4096
	// wireHelloTimeout is how long a client waits for the ack of its hello before it reports an incompatible peer.
	wireHelloTimeout = 10 * time.Second
)

// Topic names one stream of one market: the unit a client subscribes to.
type Topic struct {
	Kind   uint8
	Venue  string
	Market string
	Symbol string
}

// FrameHeader is the fixed header of a frame. Kind is the stream kind of the topic, Market the id of its
// (venue, market) in the topic table, Topic the id of the subscribed topic and Sid the instrument the frame is
// for (0 = none or unresolved).
type FrameHeader struct {
	Kind     uint8
	Flags    uint16
	Market   uint16
	Topic    uint32
	Sid      int32
	TFSecs   uint32
	Interval uint32
}

// Append writes the 24 header bytes: type, kind, flags u16, market u16, reserved u16, topic u32, sid i32,
// tfSecs u32, interval u32 (little endian).
func (h FrameHeader) Append(dst []byte) []byte {
	dst = append(dst, wireFrame, h.Kind)
	dst = binary.LittleEndian.AppendUint16(dst, h.Flags)
	dst = binary.LittleEndian.AppendUint16(dst, h.Market)
	dst = binary.LittleEndian.AppendUint16(dst, 0)
	dst = binary.LittleEndian.AppendUint32(dst, h.Topic)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(h.Sid))
	dst = binary.LittleEndian.AppendUint32(dst, h.TFSecs)
	return binary.LittleEndian.AppendUint32(dst, h.Interval)
}

// ParseFrameHeader reads the header of a frame message (the type byte included).
func ParseFrameHeader(b []byte) (FrameHeader, error) {
	if len(b) < FrameHeaderSize || b[0] != wireFrame {
		return FrameHeader{}, ErrShortFrame
	}
	return FrameHeader{
		Kind:     b[1],
		Flags:    binary.LittleEndian.Uint16(b[2:]),
		Market:   binary.LittleEndian.Uint16(b[4:]),
		Topic:    binary.LittleEndian.Uint32(b[8:]),
		Sid:      int32(binary.LittleEndian.Uint32(b[12:])),
		TFSecs:   binary.LittleEndian.Uint32(b[16:]),
		Interval: binary.LittleEndian.Uint32(b[20:]),
	}, nil
}

// TopicInfo is a subscribed topic as the client knows it. The table of topics is rebuilt on every (re)connect, so
// whatever the receiver caches in Aux (for example the instrument a symbol resolved to) starts fresh with it.
type TopicInfo struct {
	Topic
	Aux atomic.Int64
}

// Frame is a received frame with its topic resolved. Fields maps the field ids of the body to names.
type Frame struct {
	Header FrameHeader
	Topic  *TopicInfo
	Body   []byte
	Fields []string
}

// WireMsg wraps a wire payload into the message that carries it.
func WireMsg(body []byte) *IOMsg {
	return &IOMsg{Action: WireAction, Data: body, NoCompress: len(body) < wirePlainMax}
}

// TopicsMsg builds the subscribe ('S') or unsubscribe ('U') message of topics.
func TopicsMsg(unsub bool, topics []Topic) *IOMsg {
	typ := wireSub
	if unsub {
		typ = wireUnsub
	}
	e := Enc{B: make([]byte, 0, 16+24*len(topics))}
	e.U8(typ)
	e.Uvarint(uint64(len(topics)))
	for _, t := range topics {
		e.U8(t.Kind)
		e.Str(t.Venue)
		e.Str(t.Market)
		e.Str(t.Symbol)
	}
	return WireMsg(e.B)
}

// wireRegistry is the interning state of a server: topics, markets and field names get their ids here.
type wireRegistry struct {
	mu         sync.RWMutex
	topics     map[Topic]uint32
	topicList  []Topic // id-1
	markets    map[[2]string]uint16
	marketList [][2]string // id-1
	fields     map[string]uint32
	fieldNames []string
}

func (r *wireRegistry) marketLocked(venue, market string) uint16 {
	key := [2]string{venue, market}
	if id, ok := r.markets[key]; ok {
		return id
	}
	if r.markets == nil {
		r.markets = make(map[[2]string]uint16)
	}
	r.marketList = append(r.marketList, key)
	id := uint16(len(r.marketList))
	r.markets[key] = id
	return id
}

func (r *wireRegistry) topic(t Topic) (uint32, uint16) {
	r.mu.RLock()
	id, ok := r.topics[t]
	mid := r.markets[[2]string{t.Venue, t.Market}]
	r.mu.RUnlock()
	if ok {
		return id, mid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if id, ok = r.topics[t]; ok {
		return id, r.marketLocked(t.Venue, t.Market)
	}
	if r.topics == nil {
		r.topics = make(map[Topic]uint32)
	}
	r.topicList = append(r.topicList, t)
	id = uint32(len(r.topicList))
	r.topics[t] = id
	return id, r.marketLocked(t.Venue, t.Market)
}

func (r *wireRegistry) field(name string) uint32 {
	r.mu.RLock()
	id, ok := r.fields[name]
	r.mu.RUnlock()
	if ok {
		return id
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if id, ok = r.fields[name]; ok {
		return id
	}
	if r.fields == nil {
		r.fields = make(map[string]uint32)
	}
	id = uint32(len(r.fieldNames))
	r.fieldNames = append(r.fieldNames, name)
	r.fields[name] = id
	return id
}

func (r *wireRegistry) fieldCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.fieldNames)
}

func (r *wireRegistry) fieldsFrom(from, to int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.fieldNames[from:to]...)
}

// WireTopic interns a topic and returns its id and the id of its market.
func (s *ServerIO) WireTopic(t Topic) (id uint32, market uint16) { return s.wire.topic(t) }

// WireField interns a field name of series rows and returns its id.
func (s *ServerIO) WireField(name string) uint32 { return s.wire.field(name) }

// WireWanted reports whether a connected client subscribed to the topic.
func (s *ServerIO) WireWanted(topic uint32) bool {
	for _, conn := range s.ConnectionsSnapshot() {
		if bc, ok := conn.(*BanConn); ok && bc.wireSubscribed(topic) {
			return true
		}
	}
	return false
}

// BroadcastFrame sends a frame to the clients subscribed to h.Topic and returns how many connections took it.
// Frames of one connection are queued and written by one goroutine, so they arrive in the order of the calls;
// a connection whose queue is full loses the frame (logged), and the field names the frame needs are always
// queued before it.
func (s *ServerIO) BroadcastFrame(h FrameHeader, body []byte) int {
	frame := make([]byte, 0, FrameHeaderSize+len(body))
	frame = h.Append(frame)
	frame = append(frame, body...)
	var plain *IOMsgRaw
	sent := 0
	for _, conn := range s.ConnectionsSnapshot() {
		bc, ok := conn.(*BanConn)
		if !ok {
			continue
		}
		if bc.IsClosed() {
			s.RemoveConnection(conn)
			continue
		}
		if !bc.wireSubscribed(h.Topic) {
			continue
		}
		var raw *IOMsgRaw
		if key := bc.GetAesKey(); key == "" {
			if plain == nil {
				var err *errs.Error
				if plain, err = WireMsg(frame).Marshal(""); err != nil {
					log.Warn("marshal wire frame fail", zap.Error(err))
					return sent
				}
			}
			raw = plain
		} else {
			var err *errs.Error
			if raw, err = WireMsg(frame).Marshal(key); err != nil {
				log.Warn("marshal wire frame fail", zap.String("remote", bc.GetRemote()), zap.Error(err))
				continue
			}
		}
		if bc.wireQueueFrame(s, raw) {
			sent++
		}
	}
	return sent
}

// wireSubscribed reports whether the connection subscribed to the topic.
func (c *BanConn) wireSubscribed(topic uint32) bool {
	c.wire.mu.Lock()
	_, ok := c.wire.topics[topic]
	c.wire.mu.Unlock()
	return ok
}

// wireState is the wire plane state of one connection: the subscription and send queue of a server side, the
// topic and field tables of a client side.
type wireState struct {
	mu         sync.Mutex
	version    uint16
	topics     map[uint32]struct{}
	fieldsSent int
	queue      chan *IOMsgRaw
	drops      atomic.Int64
	dropLogged atomic.Int64

	tmu     sync.RWMutex
	markets map[uint16][2]string
	known   map[uint32]*TopicInfo
	fields  []string
	acked   atomic.Bool
	failed  atomic.Pointer[string]
}

// WireReady reports whether the peer acknowledged the hello of this connection (client side).
func (c *BanConn) WireReady() bool { return c.wire.acked.Load() }

// WireError is the text of the last error the peer reported on the wire plane ("" = none).
func (c *BanConn) WireError() string {
	if p := c.wire.failed.Load(); p != nil {
		return *p
	}
	return ""
}

// WirePeerVersion is the wire version the peer announced with its hello (0 = none yet; server side).
func (c *BanConn) WirePeerVersion() uint16 {
	c.wire.mu.Lock()
	defer c.wire.mu.Unlock()
	return c.wire.version
}

// RefuseWire tells the peer why it is refused and closes the connection (server side).
func (c *BanConn) RefuseWire(text string) { c.wireRefuse(wireErrOrd, text) }

// WireDrops counts the frames dropped because the queue of this connection was full.
func (c *BanConn) WireDrops() int64 { return c.wire.drops.Load() }

// SendHello starts the wire plane of a (re)connected client: it forgets the tables of the previous connection,
// announces WireVersion and, when the peer stays silent, reports it as an incompatible spider.
func (c *BanConn) SendHello() *errs.Error {
	w := &c.wire
	w.tmu.Lock()
	w.markets, w.known, w.fields = nil, nil, nil
	w.tmu.Unlock()
	w.acked.Store(false)
	w.failed.Store(nil)
	e := Enc{B: make([]byte, 0, 3)}
	e.U8(wireHello)
	e.U16(WireVersion)
	if err := c.WriteMsg(WireMsg(e.B)); err != nil {
		return err
	}
	ctx := c.context()
	time.AfterFunc(wireHelloTimeout, func() {
		if ctx.Err() == nil && !w.acked.Load() && w.failed.Load() == nil {
			log.Error("peer did not acknowledge the banio wire protocol; it is probably an older version: "+
				"spider and bot must run the same version", zap.String("remote", c.Remote), zap.Uint16("wire", WireVersion))
		}
	})
	return nil
}

// handleWire runs on the read loop of the connection.
func (c *BanConn) handleWire(body []byte) {
	if len(body) == 0 {
		return
	}
	switch body[0] {
	case wireHello, wireSub, wireUnsub:
		if c.srv != nil {
			c.handleWireServer(body)
		}
	case wireAck:
		if len(body) >= 3 && binary.LittleEndian.Uint16(body[1:]) == WireVersion {
			c.wire.acked.Store(true)
		}
	case wireError:
		d := NewDec(body[1:])
		code, text := d.U8(), d.Str()
		msg := fmt.Sprintf("banio peer refused the connection (code %d): %s", code, text)
		c.wire.failed.Store(&msg)
		log.Error(msg, zap.String("remote", c.Remote))
	case wireTopics:
		c.wireOnTopics(body[1:])
	case wireFields:
		c.wireOnFields(body[1:])
	case wireFrame:
		c.wireOnFrame(body)
	}
}

func (c *BanConn) handleWireServer(body []byte) {
	switch body[0] {
	case wireHello:
		d := NewDec(body[1:])
		ver := d.U16()
		if d.Err() != nil || ver != WireVersion {
			c.wireRefuse(wireErrVer, fmt.Sprintf("wire protocol version mismatch: peer %d, this side %d; "+
				"upgrade spider and bot together", ver, WireVersion))
			return
		}
		c.wire.mu.Lock()
		c.wire.version = ver
		c.wire.mu.Unlock()
		e := Enc{B: make([]byte, 0, 3)}
		e.U8(wireAck)
		e.U16(ver)
		if err := c.WriteMsg(WireMsg(e.B)); err != nil {
			log.Warn("write wire ack fail", zap.String("remote", c.Remote), zap.Error(err))
		}
	case wireSub, wireUnsub:
		c.wire.mu.Lock()
		ready := c.wire.version == WireVersion
		c.wire.mu.Unlock()
		if !ready {
			c.wireRefuse(wireErrOrd, "wire hello required before a subscription (older client?)")
			return
		}
		d := NewDec(body[1:])
		n := d.Count(4)
		topics := make([]Topic, 0, n)
		for range n {
			t := Topic{Kind: d.U8()}
			t.Venue, t.Market, t.Symbol = d.Str(), d.Str(), d.Str()
			topics = append(topics, t)
		}
		if d.Err() != nil {
			c.wireRefuse(wireErrSize, "bad subscription: "+d.Err().Error())
			return
		}
		c.wireSubscribe(body[0] == wireUnsub, topics)
	}
}

// wireRefuse tells the peer why it is refused and closes the connection.
func (c *BanConn) wireRefuse(code byte, text string) {
	log.Error("banio wire refused: "+text, zap.String("remote", c.Remote))
	e := Enc{B: make([]byte, 0, 8+len(text))}
	e.U8(wireError)
	e.U8(code)
	e.Str(text)
	_ = c.WriteMsg(WireMsg(e.B))
	if conn := c.getConn(); conn != nil {
		_ = conn.Close()
	}
}

func (c *BanConn) wireSubscribe(unsub bool, topics []Topic) {
	reg := &c.srv.wire
	ids := make([]uint32, len(topics))
	mids := make([]uint16, len(topics))
	for i, t := range topics {
		ids[i], mids[i] = reg.topic(t)
	}
	c.wire.mu.Lock()
	if unsub {
		for _, id := range ids {
			delete(c.wire.topics, id)
		}
		c.wire.mu.Unlock()
		return
	}
	if c.wire.topics == nil {
		c.wire.topics = make(map[uint32]struct{})
	}
	for _, id := range ids {
		c.wire.topics[id] = struct{}{}
	}
	// the table is queued under the lock that guards the topic set, so no frame of a new topic overtakes it
	var seen []uint16
	e := Enc{B: make([]byte, 0, 16+32*len(topics))}
	e.U8(wireTopics)
	for _, mid := range mids {
		dup := false
		for _, s := range seen {
			dup = dup || s == mid
		}
		if !dup {
			seen = append(seen, mid)
		}
	}
	e.Uvarint(uint64(len(seen)))
	reg.mu.RLock()
	for _, mid := range seen {
		vm := reg.marketList[mid-1]
		e.U16(mid)
		e.Str(vm[0])
		e.Str(vm[1])
	}
	reg.mu.RUnlock()
	e.Uvarint(uint64(len(topics)))
	for i, t := range topics {
		e.U32(ids[i])
		e.U8(t.Kind)
		e.U16(mids[i])
		e.Str(t.Symbol)
	}
	raw, err := WireMsg(e.B).Marshal(c.aesKey)
	if err != nil {
		c.wire.mu.Unlock()
		log.Warn("marshal wire topics fail", zap.String("remote", c.Remote), zap.Error(err))
		return
	}
	queued := c.wireEnqueueLocked(raw)
	c.wire.mu.Unlock()
	if !queued {
		log.Error("wire topic table dropped: send queue full", zap.String("remote", c.Remote))
	}
}

// wireQueueFrame queues the frame after the field names it may use.
func (c *BanConn) wireQueueFrame(s *ServerIO, raw *IOMsgRaw) bool {
	w := &c.wire
	w.mu.Lock()
	defer w.mu.Unlock()
	if total := s.wire.fieldCount(); total > w.fieldsSent {
		names := s.wire.fieldsFrom(w.fieldsSent, total)
		e := Enc{B: make([]byte, 0, 8+16*len(names))}
		e.U8(wireFields)
		e.Uvarint(uint64(w.fieldsSent))
		e.Uvarint(uint64(len(names)))
		for _, name := range names {
			e.Str(name)
		}
		delta, err := WireMsg(e.B).Marshal(c.aesKey)
		if err != nil || !c.wireEnqueueLocked(delta) {
			c.wireDropLocked()
			return false
		}
		w.fieldsSent = total
	}
	if !c.wireEnqueueLocked(raw) {
		c.wireDropLocked()
		return false
	}
	return true
}

func (c *BanConn) wireDropLocked() {
	w := &c.wire
	n := w.drops.Add(1)
	now := time.Now().UnixMilli()
	if last := w.dropLogged.Load(); now-last > 5000 && w.dropLogged.CompareAndSwap(last, now) {
		log.Warn("wire send queue full: frames dropped; the client recovers the gap from the database",
			zap.String("remote", c.Remote), zap.Int64("dropped", n), zap.Int("queue", wireQueueSize))
	}
}

// wireEnqueueLocked queues a message for the sender goroutine of the connection (w.mu held).
func (c *BanConn) wireEnqueueLocked(raw *IOMsgRaw) bool {
	w := &c.wire
	if w.queue == nil {
		if !c.beginLoop() {
			return false
		}
		w.queue = make(chan *IOMsgRaw, wireQueueSize)
		queue := w.queue
		goroutine.Detached("banio.BanConn.wireSender", func() { c.wireSender(queue) })
	}
	select {
	case w.queue <- raw:
		return true
	default:
		return false
	}
}

// wireSender writes the queued messages of the connection in order.
func (c *BanConn) wireSender(queue chan *IOMsgRaw) {
	defer c.leaveLoop()
	ctx := c.context()
	for {
		select {
		case raw := <-queue:
			if err := c.Write(raw); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warn("wire write fail", zap.String("remote", c.Remote), zap.Error(err))
			}
		case <-ctx.Done():
			return
		}
	}
}

func (c *BanConn) wireOnTopics(b []byte) {
	d := NewDec(b)
	w := &c.wire
	markets := make(map[uint16][2]string)
	for range d.Count(3) {
		id := d.U16()
		markets[id] = [2]string{d.Str(), d.Str()}
	}
	type entry struct {
		id uint32
		t  Topic
	}
	n := d.Count(7)
	entries := make([]entry, 0, n)
	for range n {
		id, kind, mid := d.U32(), d.U8(), d.U16()
		vm, ok := markets[mid]
		if !ok {
			d.fail(fmt.Errorf("banio: topic %d names unknown market %d", id, mid))
			break
		}
		entries = append(entries, entry{id, Topic{Kind: kind, Venue: vm[0], Market: vm[1], Symbol: d.Str()}})
	}
	if d.Err() != nil {
		log.Error("bad wire topic table", zap.String("remote", c.Remote), zap.Error(d.Err()))
		return
	}
	w.tmu.Lock()
	if w.known == nil {
		w.known = make(map[uint32]*TopicInfo, len(entries))
	}
	for _, e := range entries {
		w.known[e.id] = &TopicInfo{Topic: e.t}
	}
	w.tmu.Unlock()
}

func (c *BanConn) wireOnFields(b []byte) {
	d := NewDec(b)
	from := int(d.Uvarint())
	n := d.Count(1)
	names := make([]string, 0, n)
	for range n {
		names = append(names, d.Str())
	}
	w := &c.wire
	w.tmu.Lock()
	ok := d.Err() == nil && from == len(w.fields)
	if ok {
		w.fields = append(w.fields, names...)
	}
	w.tmu.Unlock()
	if !ok {
		// an out-of-sync table cannot be repaired in place: reconnect, the hello starts the tables afresh
		log.Error("wire field table out of sync; reconnecting", zap.String("remote", c.Remote), zap.Int("from", from))
		if conn := c.getConn(); conn != nil {
			_ = conn.Close()
		}
	}
}

func (c *BanConn) wireOnFrame(body []byte) {
	h, err := ParseFrameHeader(body)
	if err != nil {
		log.Error("bad wire frame header", zap.String("remote", c.Remote), zap.Error(err))
		return
	}
	handler := c.FrameHandler
	if handler == nil {
		return
	}
	w := &c.wire
	w.tmu.RLock()
	topic, ok := w.known[h.Topic]
	fields := w.fields
	w.tmu.RUnlock()
	if !ok {
		log.Warn("wire frame of an unknown topic dropped", zap.Uint32("topic", h.Topic), zap.Uint8("kind", h.Kind))
		return
	}
	handler(Frame{Header: h, Topic: topic, Body: body[FrameHeaderSize:], Fields: fields})
}
