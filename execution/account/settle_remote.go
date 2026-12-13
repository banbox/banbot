package account

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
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
		return ledger.ErrNotApplicable
	case SettleCodeReused:
		return ledger.ErrEventReused
	}
	return nil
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
	LastEventKind ledger.EventKind
	Senders       map[string]int64 // sender -> wall clock of its last message
	Degraded      bool
	Failing       []SettleFailure `json:",omitempty"`
}


// SettleFailure is one event the Hub could not apply.
type SettleFailure struct {
	EventID    string
	Kind       ledger.EventKind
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


func (t *settleTracker) record(sender string, ev ledger.BookEvent, out SettleOutcome, err error) {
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
func (b *SharedAccountBorrow) ApplySettle(ctx context.Context, sender string, ev ledger.BookEvent) (SettleOutcome, error) {
	var out SettleOutcome
	err := b.WithState(func(s *SharedAccount) error {
		applied, err := s.AccountStore.ApplyBookEvent(ctx, ev)
		switch {
		case errors.Is(err, ledger.ErrNotApplicable):
			out.Code, err = SettleCodeNotApplicable, nil
		case errors.Is(err, ledger.ErrEventReused):
			out.Code, err = SettleCodeReused, nil
		}
		out.Applied = applied && err == nil && out.Code == ""
		s.settle.record(sender, ev, out, err)
		return err
	})
	if err != nil && !errors.Is(err, ledger.ErrNotApplicable) {
		return out, err
	}
	return out, nil
}


// SettleState reads the ledger's persisted settlement schedule (the input of SettleHost.SetSource).
func (b *SharedAccountBorrow) SettleState(ctx context.Context) (store.SettleState, error) {
	var state store.SettleState
	err := b.WithState(func(s *SharedAccount) error {
		var err error
		state, err = s.AccountStore.SettleState(ctx)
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


// SettleDeliveryError is an event the emitting host could not hand to the account's ledger. The event stays due
// and is delivered again; Attempts and Since say for how long the account has been missing it.
type SettleDeliveryError struct {
	Event    string
	Kind     ledger.EventKind
	AtMS     int64
	Attempts int
	Since    int64 // wall clock of the first failure
	Err      error
}


func (e *SettleDeliveryError) Error() string {
	return fmt.Sprintf("execution: settlement event %s (%s at %d) is not delivered after %d attempts: %v", e.Event, e.Kind, e.AtMS, e.Attempts, e.Err)
}

func (e *SettleDeliveryError) Unwrap() error { return e.Err }


// SettleHealth is the delivery state of a SettleHost: Degraded while an event is due and failing.
type SettleHealth struct {
	Degraded bool
	Backlog  bool // the last tick stopped at its event budget; more is due
	Since    int64
	Failures int
	Event    string
	Kind     ledger.EventKind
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
