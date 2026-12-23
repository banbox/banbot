package dashboard

import (
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/orm/ormo"
)

// Change invalidates existing queries without exposing mutable order
// or wallet state. OrderID is encoded as a string to preserve int64 precision.
type Change struct {
	OrderID int64 `json:"order_id,omitempty,string"`
	Kind    int   `json:"order_kind,omitempty"`
	Balance bool  `json:"-"`
	// Rejected is set when a manual entry was refused after its command had been answered as submitted.
	Rejected *Rejection `json:"rejected,omitempty"`
}

// Rejection names a refused manual entry and the typed code of the refusal.
type Rejection struct {
	Symbol   string `json:"symbol"`
	Strategy string `json:"strategy"`
	Code     string `json:"code"`
}

type dashboardChangeKey struct {
	sourceID string
	orderID  int64
	kind     int
}

type dashboardSubscriber struct {
	events          chan Change
	orders, balance bool
	closed          bool
}

const dashboardDedupSize = 1024

type Stream struct {
	mu          sync.Mutex
	subscribers map[*dashboardSubscriber]struct{}
	seen        map[dashboardChangeKey]struct{}
	recent      [dashboardDedupSize]dashboardChangeKey
	next        int
}

// dashboardHub holds the live invalidation streams of one runtime, one per account. It belongs to a TradingState,
// so its lifetime is the runtime's and streams of different runtimes never meet.
type Hub struct {
	mu      sync.Mutex
	streams map[string]*Stream
	Count   atomic.Int64
}

// subscribe scopes live invalidations to one account. A closed channel signals that the consumer must refresh a
// snapshot.
func (hub *Hub) Subscribe(account string, orders, balance bool) (<-chan Change, func()) {
	sub := &dashboardSubscriber{events: make(chan Change, 256), orders: orders, balance: balance}
	hub.mu.Lock()
	stream := hub.streams[account]
	if stream == nil {
		stream = &Stream{
			subscribers: make(map[*dashboardSubscriber]struct{}),
			seen:        make(map[dashboardChangeKey]struct{}),
		}
		if hub.streams == nil {
			hub.streams = make(map[string]*Stream)
		}
		hub.streams[account] = stream
		hub.Count.Add(1)
	}
	stream.mu.Lock()
	stream.subscribers[sub] = struct{}{}
	stream.mu.Unlock()
	hub.mu.Unlock()
	return sub.events, func() {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		stream.mu.Lock()
		defer stream.mu.Unlock()
		if _, ok := stream.subscribers[sub]; !ok {
			return
		}
		delete(stream.subscribers, sub)
		if !sub.closed {
			close(sub.events)
		}
		if len(stream.subscribers) == 0 && hub.streams[account] == stream {
			delete(hub.streams, account)
			hub.Count.Add(-1)
		}
	}
}

// streamFor returns the stream of an account, or nil when nobody subscribed (a nil stream ignores events).
func (hub *Hub) StreamFor(account string) *Stream {
	if hub == nil || hub.Count.Load() == 0 {
		return nil
	}
	hub.mu.Lock()
	stream := hub.streams[account]
	hub.mu.Unlock()
	return stream
}

func (s *Stream) Publish(change Change, sourceID string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sourceID != "" {
		key := dashboardChangeKey{sourceID, change.OrderID, change.Kind}
		if _, seen := s.seen[key]; seen {
			return
		}
		delete(s.seen, s.recent[s.next])
		s.seen[key] = struct{}{}
		s.recent[s.next] = key
		s.next = (s.next + 1) % len(s.recent)
	}
	for sub := range s.subscribers {
		if sub.closed || !(sub.orders && change.OrderID > 0 || sub.balance && change.Balance) {
			continue
		}
		select {
		case sub.events <- change:
		default:
			// A slow dashboard can recover with HTTP snapshots. Never wait on
			// a socket or silently skip one event and continue its stream.
			close(sub.events)
			sub.closed = true
		}
	}
}

func (s *Stream) Order(od *ormo.InOutOrder, kind int, sourceID string, balance bool) {
	if s != nil && od != nil && od.IOrder != nil && od.ID > 0 {
		s.Publish(Change{OrderID: od.ID, Kind: kind, Balance: balance}, sourceID)
	}
}
