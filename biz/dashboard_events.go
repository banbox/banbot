package biz

import (
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
)

// DashboardChange invalidates existing queries without exposing mutable order
// or wallet state. OrderID is encoded as a string to preserve int64 precision.
type DashboardChange struct {
	OrderID int64 `json:"order_id,omitempty,string"`
	Kind    int   `json:"order_kind,omitempty"`
	Balance bool  `json:"-"`
}

type dashboardScope struct {
	runtime *core.State
	account string
}

type dashboardChangeKey struct {
	sourceID string
	orderID  int64
	kind     int
}

type dashboardSubscriber struct {
	events          chan DashboardChange
	orders, balance bool
	closed          bool
}

const dashboardDedupSize = 1024

type dashboardStream struct {
	mu          sync.Mutex
	subscribers map[*dashboardSubscriber]struct{}
	seen        map[dashboardChangeKey]struct{}
	recent      [dashboardDedupSize]dashboardChangeKey
	next        int
}

var (
	dashboardSubscriptionsMu sync.Mutex
	dashboardSubscriptions   sync.Map // dashboardScope -> *dashboardStream
	dashboardStreamCount     atomic.Int64
)

// SubscribeDashboardChanges scopes live invalidations to one runtime and
// account. A closed channel signals that the consumer must refresh a snapshot.
func SubscribeDashboardChanges(runtime *core.State, account string, orders, balance bool) (<-chan DashboardChange, func()) {
	scope := dashboardScope{runtime, account}
	sub := &dashboardSubscriber{events: make(chan DashboardChange, 256), orders: orders, balance: balance}
	dashboardSubscriptionsMu.Lock()
	value, _ := dashboardSubscriptions.Load(scope)
	stream, _ := value.(*dashboardStream)
	if stream == nil {
		stream = &dashboardStream{
			subscribers: make(map[*dashboardSubscriber]struct{}),
			seen:        make(map[dashboardChangeKey]struct{}),
		}
		dashboardSubscriptions.Store(scope, stream)
		dashboardStreamCount.Add(1)
	}
	stream.mu.Lock()
	stream.subscribers[sub] = struct{}{}
	stream.mu.Unlock()
	dashboardSubscriptionsMu.Unlock()
	return sub.events, func() {
		dashboardSubscriptionsMu.Lock()
		defer dashboardSubscriptionsMu.Unlock()
		stream.mu.Lock()
		defer stream.mu.Unlock()
		if _, ok := stream.subscribers[sub]; !ok {
			return
		}
		delete(stream.subscribers, sub)
		if !sub.closed {
			close(sub.events)
		}
		if len(stream.subscribers) == 0 {
			dashboardSubscriptions.Delete(scope)
			dashboardStreamCount.Add(-1)
		}
	}
}

func dashboardStreamFor(runtime *core.State, account string) *dashboardStream {
	if dashboardStreamCount.Load() == 0 {
		return nil
	}
	value, _ := dashboardSubscriptions.Load(dashboardScope{runtime, account})
	stream, _ := value.(*dashboardStream)
	return stream
}

func (s *dashboardStream) publish(change DashboardChange, sourceID string) {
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

func (s *dashboardStream) order(od *ormo.InOutOrder, kind int, sourceID string, balance bool) {
	if s != nil && od != nil && od.IOrder != nil && od.ID > 0 {
		s.publish(DashboardChange{OrderID: od.ID, Kind: kind, Balance: balance}, sourceID)
	}
}
