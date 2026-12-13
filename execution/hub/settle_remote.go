package hub

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/execution/account"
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

// SettleEnvelope is the settle-event message. Sender names the delivering process for diagnostics only: it is
// never part of the event identity, so any number of senders deliver the same event once.
type SettleEnvelope struct {
	Version int
	Sender  string
	Event   ledger.BookEvent
}

// SettleStateReply is the ledger's persisted settlement schedule with the protocol version of the Hub.
type SettleStateReply struct {
	Version int
	State   store.SettleState
}

func settleVersionError(version int) error {
	if version != account.SettleProtocolVersion {
		return &SettleProtocolError{Client: version, Hub: account.SettleProtocolVersion}
	}
	return nil
}

// ApplySettleEvent is the Hub end of `/v1/settle-event`.
func (h *Hub) ApplySettleEvent(ctx context.Context, key ledger.AccountKey, envelope SettleEnvelope) (account.SettleOutcome, error) {
	if err := settleVersionError(envelope.Version); err != nil {
		return account.SettleOutcome{}, err
	}
	var out account.SettleOutcome
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		out, err = account.ApplySettle(ctx, envelope.Sender, envelope.Event)
		return err
	})
	return out, err
}

// SettleState is the Hub end of `/v1/settle-state`.
func (h *Hub) SettleState(ctx context.Context, key ledger.AccountKey, version int) (store.SettleState, error) {
	if err := settleVersionError(version); err != nil {
		return store.SettleState{}, err
	}
	var state store.SettleState
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		state, err = account.SettleState(ctx)
		return err
	})
	return state, err
}

// SettleStatus is the Hub end of `/v1/settle-status`.
func (h *Hub) SettleStatus(ctx context.Context, key ledger.AccountKey) (account.SettleStatus, error) {
	var status account.SettleStatus
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		status = account.SettleStatus()
		return nil
	})
	return status, err
}

// SettlePort is the robot-side surface of the settle-event messages. *HubClient and *LocalHubPort implement it.
type SettlePort interface {
	ApplySettleEvent(ctx context.Context, account ledger.AccountKey, sender string, event ledger.BookEvent) (account.SettleOutcome, error)
	SettleState(ctx context.Context, account ledger.AccountKey) (store.SettleState, error)
	SettleStatus(ctx context.Context, account ledger.AccountKey) (account.SettleStatus, error)
}

var (
	_ SettlePort = (*HubClient)(nil)
	_ SettlePort = (*LocalHubPort)(nil)
)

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
}

func (r *RemoteSettle) clock() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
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
	ctx, cancel := context.WithTimeout(context.Background(), r.timeout())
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
func (r *RemoteSettle) Source() account.SettleSource {
	return func() (store.SettleState, error) {
		r.mu.Lock()
		if r.fails > 0 && r.clock().Before(r.nextTry) {
			err := r.lastErr
			r.mu.Unlock()
			return store.SettleState{}, err
		}
		r.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), r.timeout())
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
