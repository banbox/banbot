package execution

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Settlement events of a Hub account (day rolls, marks, funding, corporate actions, expiry ...) are produced by
// SettleHost, wherever the calendars, bars and corporate-action stores are, and applied to the ledger by the
// account's owner. For an account hosted by a separate Hub process the emitter runs in the strategy/data
// process and only the delivery crosses the socket: one idempotent message per BookEvent (`/v1/settle-event`),
// the ledger's persisted settlement state read back for resuming (`/v1/settle-state`) and a status read
// (`/v1/settle-status`). The BookEvent is carried as is, so every event kind (including the ones later added to
// the ledger) needs no protocol change.

// SettleProtocolVersion is the version of the settle-event messages. A Hub answers a message of any other
// version with *SettleProtocolError and a Hub that does not know the messages at all (older than the protocol)
// is reported as ErrSettleUnsupported: delivery never silently degrades to "no events".
const SettleProtocolVersion = 1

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
	Event   BookEvent
}

// SettleOutcome is what the ledger did with an event. Applied is false for a repeat. A non-empty Code is an
// outcome the emitting host treats as not an error (the same as for an embedded ledger).
type SettleOutcome struct {
	Applied bool   `json:",omitempty"`
	Code    string `json:",omitempty"`
}

const (
	// SettleCodeNotApplicable: the instrument's rules do not have the event (ErrNotApplicable).
	SettleCodeNotApplicable = "not_applicable"
	// SettleCodeReused: the identity was applied before with other content (ErrEventReused).
	SettleCodeReused = "event_reused"
)

// Err gives an outcome's code back as the ledger error the emitting host classifies.
func (o SettleOutcome) Err() error {
	switch o.Code {
	case SettleCodeNotApplicable:
		return ErrNotApplicable
	case SettleCodeReused:
		return ErrEventReused
	}
	return nil
}

// SettleStateReply is the ledger's persisted settlement schedule with the protocol version of the Hub.
type SettleStateReply struct {
	Version int
	State   SettleState
}

// SettleStatus is the Hub's record of the settlement events it received for one account (memory only; the
// applied event identities themselves are in the ledger). Degraded is set while an event the Hub could not
// apply is still failing: its ledger lacks it, and every later event of the same instrument is suspect.
type SettleStatus struct {
	Version       int
	Applied       int64 // events applied for the first time
	Duplicates    int64 // events seen again (another sender, a retry, a restart replay)
	Codes         int64 // events answered with a code (not applicable, reused)
	LastAppliedMS int64 // wall clock of the last applied event
	LastEventID   string
	LastEventKind EventKind
	Senders       map[string]int64 // sender -> wall clock of its last message
	Degraded      bool
	Failing       []SettleFailure `json:",omitempty"`
}

// SettleFailure is one event the Hub could not apply.
type SettleFailure struct {
	EventID    string
	Kind       EventKind
	Instrument string
	AtMS       int64
	Sender     string
	Attempts   int
	FirstMS    int64
	LastMS     int64
}

const (
	settleSendersKept  = 32
	settleFailuresKept = 32
)

// settleTracker is the Hub-side bookkeeping of one account. The zero value is ready.
type settleTracker struct {
	mu      sync.Mutex
	status  SettleStatus
	senders map[string]int64
	failing map[string]*SettleFailure
}

func (t *settleTracker) seen(sender string, nowMS int64) {
	if sender == "" {
		return
	}
	if t.senders == nil {
		t.senders = map[string]int64{}
	}
	if _, known := t.senders[sender]; !known && len(t.senders) >= settleSendersKept {
		oldest, oldestAt := "", int64(1<<62)
		for name, at := range t.senders {
			if at < oldestAt {
				oldest, oldestAt = name, at
			}
		}
		delete(t.senders, oldest)
	}
	t.senders[sender] = nowMS
}

func (t *settleTracker) record(sender string, ev BookEvent, out SettleOutcome, err error) {
	now := time.Now().UnixMilli()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.seen(sender, now)
	if err != nil {
		if t.failing == nil {
			t.failing = map[string]*SettleFailure{}
		}
		f := t.failing[ev.ID]
		if f == nil {
			if len(t.failing) >= settleFailuresKept {
				return
			}
			f = &SettleFailure{EventID: ev.ID, Kind: ev.Kind, Instrument: ev.Instrument, AtMS: ev.AtMS, FirstMS: now}
			t.failing[ev.ID] = f
		}
		f.Attempts++
		f.LastMS, f.Sender = now, sender
		return
	}
	delete(t.failing, ev.ID)
	switch {
	case out.Code != "":
		t.status.Codes++
	case out.Applied:
		t.status.Applied++
		t.status.LastAppliedMS, t.status.LastEventID, t.status.LastEventKind = now, ev.ID, ev.Kind
	default:
		t.status.Duplicates++
	}
}

func (t *settleTracker) snapshot() SettleStatus {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.status
	s.Version = SettleProtocolVersion
	s.Senders = make(map[string]int64, len(t.senders))
	for name, at := range t.senders {
		s.Senders[name] = at
	}
	for _, f := range t.failing {
		s.Failing = append(s.Failing, *f)
	}
	sort.Slice(s.Failing, func(i, j int) bool {
		return s.Failing[i].AtMS < s.Failing[j].AtMS || s.Failing[i].AtMS == s.Failing[j].AtMS && s.Failing[i].EventID < s.Failing[j].EventID
	})
	s.Degraded = len(s.Failing) > 0
	return s
}

// ApplySettle applies a settlement event to the account's ledger in its serial section: the one apply path of
// every emitter, whether the emitting SettleHost runs beside the account or in another process. A repeat is
// harmless (the identity is persisted with the ledger); an event the rules do not have, or whose identity was
// applied with other content, is an outcome code, not an error. Any other failure is returned and recorded as a
// failing event in the account's settle status until the same event applies.
func (b *SharedAccountBorrow) ApplySettle(ctx context.Context, sender string, ev BookEvent) (SettleOutcome, error) {
	var out SettleOutcome
	err := b.WithState(func(s *SharedAccount) error {
		applied, err := s.store.ApplyBookEvent(ctx, ev)
		switch {
		case errors.Is(err, ErrNotApplicable):
			out.Code, err = SettleCodeNotApplicable, nil
		case errors.Is(err, ErrEventReused):
			out.Code, err = SettleCodeReused, nil
		}
		out.Applied = applied && err == nil && out.Code == ""
		s.settle.record(sender, ev, out, err)
		return err
	})
	if err != nil && !errors.Is(err, ErrNotApplicable) {
		return out, err
	}
	return out, nil
}

// SettleState reads the ledger's persisted settlement schedule (the input of SettleHost.SetSource).
func (b *SharedAccountBorrow) SettleState(ctx context.Context) (SettleState, error) {
	var state SettleState
	err := b.WithState(func(s *SharedAccount) error {
		var err error
		state, err = s.store.SettleState(ctx)
		return err
	})
	return state, err
}

// SettleStatus is the account's settlement delivery record.
func (b *SharedAccountBorrow) SettleStatus() SettleStatus {
	var status SettleStatus
	_ = b.WithState(func(s *SharedAccount) error { status = s.settle.snapshot(); return nil })
	return status
}

func settleVersionError(version int) error {
	if version != SettleProtocolVersion {
		return &SettleProtocolError{Client: version, Hub: SettleProtocolVersion}
	}
	return nil
}

// ApplySettleEvent is the Hub end of `/v1/settle-event`.
func (h *Hub) ApplySettleEvent(ctx context.Context, key AccountKey, envelope SettleEnvelope) (SettleOutcome, error) {
	if err := settleVersionError(envelope.Version); err != nil {
		return SettleOutcome{}, err
	}
	var out SettleOutcome
	err := h.use(ctx, key, func(account *SharedAccountBorrow) error {
		var err error
		out, err = account.ApplySettle(ctx, envelope.Sender, envelope.Event)
		return err
	})
	return out, err
}

// SettleState is the Hub end of `/v1/settle-state`.
func (h *Hub) SettleState(ctx context.Context, key AccountKey, version int) (SettleState, error) {
	if err := settleVersionError(version); err != nil {
		return SettleState{}, err
	}
	var state SettleState
	err := h.use(ctx, key, func(account *SharedAccountBorrow) error {
		var err error
		state, err = account.SettleState(ctx)
		return err
	})
	return state, err
}

// SettleStatus is the Hub end of `/v1/settle-status`.
func (h *Hub) SettleStatus(ctx context.Context, key AccountKey) (SettleStatus, error) {
	var status SettleStatus
	err := h.use(ctx, key, func(account *SharedAccountBorrow) error {
		status = account.SettleStatus()
		return nil
	})
	return status, err
}

// SettlePort is the robot-side surface of the settle-event messages. *HubClient and *LocalHubPort implement it.
type SettlePort interface {
	ApplySettleEvent(ctx context.Context, account AccountKey, sender string, event BookEvent) (SettleOutcome, error)
	SettleState(ctx context.Context, account AccountKey) (SettleState, error)
	SettleStatus(ctx context.Context, account AccountKey) (SettleStatus, error)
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

// SettleDeliveryError is an event the emitting host could not hand to the account's ledger. The event stays due
// and is delivered again; Attempts and Since say for how long the account has been missing it.
type SettleDeliveryError struct {
	Event    string
	Kind     EventKind
	AtMS     int64
	Attempts int
	Since    int64 // wall clock of the first failure
	Err      error
}

func (e *SettleDeliveryError) Error() string {
	return fmt.Sprintf("execution: settlement event %s (%s at %d) is not delivered after %d attempts: %v", e.Event, e.Kind, e.AtMS, e.Attempts, e.Err)
}
func (e *SettleDeliveryError) Unwrap() error { return e.Err }

// RemoteSettle delivers the events of a SettleHost to a Hub account over a SettlePort: the transport half of the
// one settlement mechanism (the emitter, the event identities and the resume logic are SettleHost's). After a
// failed delivery it backs off (1s doubling to 30s) and fails fast meanwhile, so a Hub that is down or hung
// costs the caller's bar loop one timeout, not one per event.
type RemoteSettle struct {
	Port    SettlePort
	Account AccountKey
	Sender  string
	// Timeout overrides SettleDeliveryTimeout.
	Timeout time.Duration

	mu      sync.Mutex
	fails   int
	nextTry time.Time
	lastErr error
	now     func() time.Time
}

func (r *RemoteSettle) clock() time.Time {
	if r.now != nil {
		return r.now()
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
func (r *RemoteSettle) Apply(ev BookEvent) error {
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
func (r *RemoteSettle) Source() SettleSource {
	return func() (SettleState, error) {
		r.mu.Lock()
		if r.fails > 0 && r.clock().Before(r.nextTry) {
			err := r.lastErr
			r.mu.Unlock()
			return SettleState{}, err
		}
		r.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), r.timeout())
		defer cancel()
		state, err := r.Port.SettleState(ctx, r.Account)
		r.mu.Lock()
		defer r.mu.Unlock()
		if err != nil {
			return SettleState{}, r.backoff(err)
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

// SettleHealth is the delivery state of a SettleHost: Degraded while an event is due and failing.
type SettleHealth struct {
	Degraded bool
	Backlog  bool // the last tick stopped at its event budget; more is due
	Since    int64
	Failures int
	Event    string
	Kind     EventKind
	AtMS     int64
	Cause    string
	// Warnings are receivables the host did not schedule for payment (SettleWarning): visible, not degraded.
	Warnings []SettleWarning `json:",omitempty"`
}

// Err is the typed error of a degraded state, nil when healthy.
func (h SettleHealth) Err() error {
	if !h.Degraded {
		return nil
	}
	return &SettleDeliveryError{Event: h.Event, Kind: h.Kind, AtMS: h.AtMS, Attempts: h.Failures, Since: h.Since, Err: errors.New(h.Cause)}
}
