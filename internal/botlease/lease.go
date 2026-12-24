// Package botlease reads the placement lease of a live bot. A supervisor that may start the same bot elsewhere
// numbers each placement (the run epoch) and keeps a small file {"epoch":N,"expires_at_ms":M} on the host of the
// current one. The engine asks before it sends to a venue:
//
//   - valid: trade;
//   - expired, missing or unreadable: no new entries and resting entries are cancelled; reductions and cancels
//     go on;
//   - another epoch: the bot was placed elsewhere, this process sends nothing and exits.
//
// Without BanBotLeaseFile there is no lease and every check passes (Guard is nil).
package botlease

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	EnvFile  = "BanBotLeaseFile"
	EnvEpoch = "BanBotRunEpoch"
	// EnvExpiredExits selects what an expired lease still lets through. Unset or "reduce_only" (the default):
	// only orders that reduce the venue position (and native protective orders). "all_exits": every order that
	// only closes strategy lots, also one netted against another strategy that raises the venue position.
	EnvExpiredExits = "BanBotLeaseExpiredExits"
	ExitsAll        = "all_exits"

	// Skew is how far past its expiry a lease is still honoured: the writer and the bot share a host clock.
	Skew = 2 * time.Second
	// maxAge is the oldest read a decision is made from.
	maxAge = time.Second
	// maxRemaining bounds how far ahead a lease can be trusted from one read, whatever the wall clock says.
	maxRemaining = 2 * time.Minute
	// PausedText is the line a paused bot logs and reports; supervisors match it.
	PausedText = "entries paused: lease expired"
)

// ErrSuperseded ends a run whose bot was placed elsewhere.
var ErrSuperseded = startfail.Sentinel("lease_superseded", "this bot process was superseded by a newer placement of the bot: it stopped trading and sends nothing")

// State is what the lease allows.
type State uint8

const (
	Valid State = iota
	Expired
	Superseded
)

// Status is the outcome of one check.
type Status struct {
	State  State
	Reason string // why it is not valid: expired, missing, unreadable, superseded
}

// Clock is the time of a Guard. Mono only moves forward and ignores wall clock changes.
type Clock interface {
	Wall() time.Time
	Mono() time.Duration
}

type systemClock struct{ start time.Time }

func (c systemClock) Wall() time.Time     { return time.Now().Round(0) }
func (c systemClock) Mono() time.Duration { return time.Since(c.start) }

type leaseFile struct {
	Epoch     int64 `json:"epoch"`
	ExpiresMS int64 `json:"expires_at_ms"`
}

// Guard judges the lease of one process. A nil Guard allows everything.
type Guard struct {
	path  string
	epoch int64
	clock Clock
	board func(code, key, message string, params map[string]any, open bool)
	// allExits is the EnvExpiredExits choice "all_exits".
	allExits bool

	mu        sync.Mutex
	read      bool
	readAt    time.Duration
	lease     leaseFile
	failure   string // "" when lease holds a parsed file
	deadline  time.Duration
	status    Status
	reported  bool
	superOnce bool
}

// New is the guard of the lease file path for the placement epoch; clock nil is the system clock.
func New(path string, epoch int64, clock Clock) *Guard {
	if clock == nil {
		clock = systemClock{start: time.Now()}
	}
	return &Guard{path: path, epoch: epoch, clock: clock, board: func(code, key, message string, params map[string]any, open bool) {
		if open {
			botstatus.Set(code, key, message, params)
		} else {
			botstatus.Clear(code, key)
		}
	}}
}

var process = sync.OnceValue(func() *Guard {
	path := os.Getenv(EnvFile)
	if path == "" {
		return nil
	}
	epoch, err := strconv.ParseInt(os.Getenv(EnvEpoch), 10, 64)
	if err != nil || epoch <= 0 {
		// no epoch to compare with: the lease cannot be honoured, so entries stay paused
		log.Error("lease file configured without a run epoch", zap.String("env", EnvEpoch))
		epoch = 0
	}
	g := New(path, epoch, nil)
	g.allExits = os.Getenv(EnvExpiredExits) == ExitsAll
	return g
})

// NewBound is the guard of the lease another process bound for one of its strategies at this account owner;
// key distinguishes its conditions in the status file.
func NewBound(path string, epoch int64, allExits bool, key string) *Guard {
	g := New(path, epoch, nil)
	g.allExits = allExits
	board := g.board
	g.board = func(code, _, message string, params map[string]any, open bool) {
		board(code, key, message, params, open)
	}
	return g
}

// Binding is what an account owner needs to enforce the same lease. ok is false without a lease.
func (g *Guard) Binding() (path string, epoch int64, allExits, ok bool) {
	if g == nil {
		return "", 0, false, false
	}
	return g.path, g.epoch, g.allExits, true
}

// AllExits reports whether an expired lease lets every closing order through (see EnvExpiredExits).
func (g *Guard) AllExits() bool { return g != nil && g.allExits }

// Process is the guard the environment of this process asks for, nil without a lease.
func Process() *Guard { return process() }

// Check reads the lease when the last read is older than maxAge and judges it now. Superseded is final.
func (g *Guard) Check() Status {
	if g == nil {
		return Status{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.superOnce {
		return g.status
	}
	mono := g.clock.Mono()
	if !g.read || mono-g.readAt >= maxAge {
		g.load(mono)
	}
	next := g.judge(mono)
	if next != g.status || !g.reported {
		g.report(next)
		g.status, g.reported = next, true
	}
	return next
}

func (g *Guard) load(mono time.Duration) {
	g.read, g.readAt = true, mono
	data, err := os.ReadFile(g.path)
	if err != nil {
		g.failure = "unreadable"
		if errors.Is(err, os.ErrNotExist) {
			g.failure = "missing"
		}
		return
	}
	var f leaseFile
	if json.Unmarshal(data, &f) != nil || f.Epoch <= 0 || f.ExpiresMS <= 0 {
		g.failure = "unreadable"
		return
	}
	g.failure = ""
	if f == g.lease {
		return // the same lease keeps its deadline: a wall clock set back does not extend it
	}
	g.lease = f
	remaining := min(time.Duration(f.ExpiresMS-g.clock.Wall().UnixMilli())*time.Millisecond, maxRemaining)
	g.deadline = mono + remaining + Skew
}

func (g *Guard) judge(mono time.Duration) Status {
	switch {
	case g.failure != "":
		return Status{Expired, g.failure}
	case g.epoch <= 0:
		return Status{Expired, "unreadable"}
	case g.lease.Epoch != g.epoch:
		g.superOnce = true
		return Status{Superseded, "superseded"}
	// monotonic for a wall clock set back, wall for a host that was suspended
	case mono >= g.deadline || g.clock.Wall().UnixMilli() >= g.lease.ExpiresMS+Skew.Milliseconds():
		return Status{Expired, "expired"}
	}
	return Status{}
}

func (g *Guard) report(next Status) {
	switch next.State {
	case Valid:
		if g.reported {
			log.Info("entries resumed: lease renewed", zap.Int64("epoch", g.epoch))
		}
		g.board(botstatus.LeaseExpired, "", "", nil, false)
	case Expired:
		log.Warn(PausedText, zap.String("reason", next.Reason), zap.Int64("epoch", g.epoch))
		g.board(botstatus.LeaseExpired, "", PausedText+" ("+next.Reason+")",
			map[string]any{"reason": next.Reason, "epoch": g.epoch}, true)
	case Superseded:
		log.Error(ErrSuperseded.Error(), zap.Int64("epoch", g.epoch), zap.Int64("lease_epoch", g.lease.Epoch))
		g.board(botstatus.Superseded, "", ErrSuperseded.Error(),
			map[string]any{"epoch": g.epoch, "lease_epoch": g.lease.Epoch}, true)
	}
}

// EntriesAllowed reports whether new exposure may be opened.
func (g *Guard) EntriesAllowed() bool { return g.Check().State == Valid }

// Superseded reports whether nothing may be sent any more.
func (g *Guard) Superseded() bool { return g.Check().State == Superseded }

// Watch checks the lease every interval until ctx ends, so that changes are reported while nothing trades; it calls
// superseded once when the bot was placed elsewhere.
func (g *Guard) Watch(ctx context.Context, interval time.Duration, superseded func()) {
	if g == nil {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if g.Check().State == Superseded {
			superseded()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
