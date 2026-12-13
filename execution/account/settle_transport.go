package account

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

var (
	// ErrSettleProtocol is the class of *SettleProtocolError.
	ErrSettleProtocol = errors.New("execution: settle-event protocol version mismatch")
	// ErrSettleUnsupported is returned by a client whose Hub does not serve the settle-event messages.
	ErrSettleUnsupported = errors.New("execution: the Hub does not serve settle events (upgrade the Hub host)")
)

// SettleProtocolError is a message whose protocol version the Hub does not speak.
type SettleProtocolError struct {
	Client int // version of the message
	Hub    int // version the Hub speaks
}

func (e *SettleProtocolError) Error() string {
	return fmt.Sprintf("execution: settle-event protocol version %d is not served by this Hub (it speaks version %d); upgrade the older side", e.Client, e.Hub)
}

func (e *SettleProtocolError) Is(target error) bool { return target == ErrSettleProtocol }

// SettlePort is the robot-side surface of the settle-event messages. *HubClient and *LocalHubPort implement it.
type SettlePort interface {
	ApplySettleEvent(ctx context.Context, key ledger.AccountKey, sender string, event ledger.BookEvent) (SettleOutcome, error)
	SettleState(ctx context.Context, key ledger.AccountKey) (store.SettleState, error)
	SettleStatus(ctx context.Context, key ledger.AccountKey) (SettleStatus, error)
}

// MarketStatePort is the optional robot-side message that hands a paper venue its market state. *HubClient and
// *LocalHubPort implement it; a port without it leaves the paper venue's fills unguarded (RemoteSettle.MarketSink).
type MarketStatePort interface {
	SetMarketState(ctx context.Context, key ledger.AccountKey, instrument string, state ledger.MarketState) error
}

const (
	// SettleDeliveryTimeout bounds one event delivery: an owner that does not answer within it is failing.
	SettleDeliveryTimeout = 10 * time.Second
	settleBackoffMin      = time.Second
	settleBackoffMax      = 30 * time.Second
)

// RemoteSettle delivers the events of a SettleHost to a Hub account over a SettlePort: the transport half of the
// one settlement mechanism (the emitter, the event identities and the resume logic are SettleHost's). After a
// failed delivery it backs off (1s doubling to 30s) and fails fast meanwhile, so a Hub that is down or hung
// costs the caller's bar loop one timeout, not one per event.
type RemoteSettle struct {
	Port    SettlePort
	Account ledger.AccountKey
	Sender  string
	// Timeout overrides SettleDeliveryTimeout.
	Timeout time.Duration

	mu      sync.Mutex
	fails   int
	nextTry time.Time
	lastErr error
	Now     func() time.Time `json:"-"`
	// Ctx is the lifetime of the transport; each RPC derives its timeout from it. Nil roots the RPC at
	// context.Background (see rpcContext).
	Ctx context.Context `json:"-"`
}

// rpcContext bounds one RPC by the delivery timeout under the transport's lifetime. The SettleHost apply and
// source callbacks carry no context, so a transport without Ctx roots the bounded call here.
func (r *RemoteSettle) rpcContext() (context.Context, context.CancelFunc) {
	parent := r.Ctx
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, r.timeout())
}

func (r *RemoteSettle) clock() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return WallClock()
}

func (r *RemoteSettle) timeout() time.Duration {
	if r.Timeout > 0 {
		return r.Timeout
	}
	return SettleDeliveryTimeout
}

// permanent reports a failure retrying cannot cure.
func settlePermanent(err error) bool {
	return errors.Is(err, ErrSettleProtocol) || errors.Is(err, ErrSettleUnsupported)
}

func (r *RemoteSettle) backoff(err error) error {
	r.fails++
	r.lastErr = err
	delay := settleBackoffMin << min(r.fails-1, 5)
	if delay > settleBackoffMax || settlePermanent(err) {
		delay = settleBackoffMax
	}
	r.nextTry = r.clock().Add(delay)
	return err
}

// Apply is the SettleHost apply function.
func (r *RemoteSettle) Apply(ev ledger.BookEvent) error {
	r.mu.Lock()
	if r.fails > 0 && r.clock().Before(r.nextTry) {
		err := r.lastErr
		r.mu.Unlock()
		return err
	}
	r.mu.Unlock()
	ctx, cancel := r.rpcContext()
	defer cancel()
	out, err := r.Port.ApplySettleEvent(ctx, r.Account, r.Sender, ev)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		return r.backoff(err)
	}
	r.fails, r.lastErr = 0, nil
	return out.Err()
}

// Source is the SettleHost source: the ledger's settlement state, read from the Hub.
func (r *RemoteSettle) Source() SettleSource {
	return func() (store.SettleState, error) {
		r.mu.Lock()
		if r.fails > 0 && r.clock().Before(r.nextTry) {
			err := r.lastErr
			r.mu.Unlock()
			return store.SettleState{}, err
		}
		r.mu.Unlock()
		ctx, cancel := r.rpcContext()
		defer cancel()
		state, err := r.Port.SettleState(ctx, r.Account)
		r.mu.Lock()
		defer r.mu.Unlock()
		if err != nil {
			return store.SettleState{}, r.backoff(err)
		}
		r.fails, r.lastErr = 0, nil
		return state, nil
	}
}

// Probe checks that the Hub serves this protocol version. It fails with ErrSettleProtocol or
// ErrSettleUnsupported when it does not (a startup error: nothing can be delivered), and with the transport
// error when the Hub cannot be reached right now (delivery degrades and retries).
func (r *RemoteSettle) Probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout())
	defer cancel()
	_, err := r.Port.SettleStatus(ctx, r.Account)
	return err
}

// MarketSink is the SettleHost's market-state sink over the Hub: nil when the port does not carry the message.
// Its own failures do not share the event backoff (a Hub without the message must not stall the events).
func (r *RemoteSettle) MarketSink() MarketStateSink {
	port, ok := r.Port.(MarketStatePort)
	if !ok {
		return nil
	}
	return remoteMarketSink{r, port}
}

type remoteMarketSink struct {
	r    *RemoteSettle
	port MarketStatePort
}

func (s remoteMarketSink) SetMarketState(_ context.Context, instrument string, state ledger.MarketState) error {
	ctx, cancel := s.r.rpcContext()
	defer cancel()
	return s.port.SetMarketState(ctx, s.r.Account, instrument, state)
}
