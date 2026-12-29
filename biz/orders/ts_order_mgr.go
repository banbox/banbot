package orders

import (
	"cmp"
	"github.com/banbox/banbot/btime"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/strat/refusal"

	"github.com/banbox/banbot/strat/engine"

	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	rollspkg "github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

type hubWriter struct {
	Expected uint64
	Lease    exacct.StrategyWriterLease
	Sequence uint64
}

type HubFrozenCommand struct {
	Hash    string
	Pending *exacct.PendingCommand
	Exit    *exacct.TimeSeriesExitCommand
	OrderID int64
	Results []exacct.TimeSeriesExitResult
	Done    bool
	// Rejected marks a command the owner refused before committing anything.
	// It is finished: resending it unchanged would be refused forever.
	Rejected bool `json:",omitempty"`
	// Attempts counts the failed sends of an edit command (see finishEditLocked).
	Attempts int `json:",omitempty"`
	// Edit is what an edit command changes, so that it can be rebuilt on a newer state of its lot. Additive.
	Edit *HubEdit `json:",omitempty"`
	// DoneMS is when the command finished, on the committer's clock; the retention of finished commands counts
	// from it (ts_command_retention.go). Additive: 0 in journals written before it, which start counting at
	// their first sweep.
	DoneMS int64 `json:",omitempty"`

	// Memory only: the asynchronous sender (hub_order_send.go) is applying the command, how often the owner
	// could not take it, when it is offered again, and the admission state to give back if the entry is refused.
	inflight      bool
	sendFails     int
	retryAt       time.Time
	prevAdmission *tsEntryAdmission
	// when the sends started failing, and whether that was reported
	failedSince time.Time
	alarmed     bool
	// requestID is the entry's CommandID while this process may still report its outcome (ts_entry_watch.go).
	requestID string
	// replacedBy is the command an edit was rebuilt as.
	replacedBy *HubFrozenCommand
}

type HubOrderJournal struct {
	OrderKinds        map[string]map[string]ledger.IntentKind
	FillTotals        map[string]hubFillTotal
	PendingDeliveries []hubOrderDelivery
	// EntryDrops is the outbox of OdChgExitFill callbacks for entry requests the
	// manager dropped (hub_order_entry_end.go). EndNotifyInit marks a journal
	// whose already-ended unfilled lots were seen once (see poll).
	EntryDrops    []hubOrderDelivery `json:",omitempty"`
	EndNotifyInit bool               `json:",omitempty"`
	Admission     tsEntryAdmission

	Version           string
	Account           ledger.AccountKey
	WriterID, Session string
	Serial            int64
	// OrderSeq numbers the facade order IDs of a live journal; unlike Serial it is never given back.
	OrderSeq int64 `json:",omitempty"`
	Writers  map[ledger.StrategyID]*hubWriter
	Commands map[string]*HubFrozenCommand
	Cursor   int64
	Lots     map[string]*HubProjectedLot
	// Retired are the tombstones of the settled lots dropped from Lots (ts_order_retention.go): lot key to the
	// time it was dropped. Additive: journals without it load unchanged.
	Retired map[string]int64 `json:",omitempty"`
	// RetiredCommands are the tombstones of the finished commands dropped from Commands: command key to the time
	// it was dropped (ts_command_retention.go). Additive.
	RetiredCommands map[string]int64 `json:",omitempty"`
	// Plans/Followups hold the robot-side take-profit ladder and OCO state
	// (hub_order_ladder.go). Additive: journals without them load unchanged.
	Plans     map[string]*HubLotPlan  `json:",omitempty"`
	Followups map[string]*HubFollowup `json:",omitempty"`
	// RollIntents are the entry legs of positions closed at a contract roll, recorded before the old leg is
	// sent (hub_roll.go): a restart between the two legs places the missing one, once.
	RollIntents map[string]*HubRollIntent `json:",omitempty"`
	// EditFailures is the outbox of order edits that were given up (ts_order_edit.go). Additive.
	EditFailures []hubEditFailure `json:",omitempty"`
}

type TSOrderMgr struct {
	Deps     *biz.RuntimeDeps
	Config   biz.HubOrderBridgeConfig
	callback FnOdCb
	Mu       tsMutex
	dropped  map[string]int64 // entry command id -> order id of the drops seen by this process (guarded by Mu)
	Journal  HubOrderJournal
	// stamp mirrors Journal.Serial/Cursor and counts the sends in flight, so the account reader can read them without
	// m.Mu: a poll holds Mu while it saves the journal (an fsync) on every tick, which must not look like a command.
	stamp     orderStamp
	Jobs      map[TSJobIdentity]*strat.StratJob
	archiver  orderArchiver
	Pending   map[string]ledger.PendingDefinition
	Backoff   map[string]*hubBackoff    // per-lot follow-up retry state, memory only
	unwatched map[string]*unwatchedSpan // late bars per symbol (stopsUnwatched), memory only
	// eventExact holds, while an event is folded, the unrounded inverse notional of its ledger entries (memory only).
	eventExact map[int64]dnum.Dec
	// takeoverWarned dedupes takeover warnings; memory only.
	takeoverWarned map[string]bool
	// tombstoneSweepAt is when Journal.Retired is next swept for tombstones past their memory (memory only).
	tombstoneSweepAt int64
	// commandSweepAt/commandCapWarnAt pace the retention scan of finished commands and its over-cap warning;
	// commandCapHits counts the sweeps that found the table over the cap with nothing droppable (memory only).
	commandSweepAt, commandCapWarnAt int64
	commandCapHits                   atomic.Int64
	// marks: last price per symbol seen by UpdateByDataSeries (mark for the
	// profit fields of open views). infoMu guards infoStage/infoWarned, the
	// staging area of strategy SetInfo writes (see hub_order_view_state.go); it is
	// never held together with, or waited for under, mu.
	marks      map[string]float64
	sids       map[string]int32
	infoMu     sync.Mutex
	infoStage  map[int64]map[string]hubInfoWrite
	infoWarned map[string]bool
	failed     failedEdits
	edits      editRevisions // gives a retried edit way to a newer one (ts_edit_retry.go)
	lastError  error
	started    bool
	Ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	commit     tsCommitter
	saves      atomic.Int64
	witness    journalWitness // what the last save wrote: the backstop of the skipped saves (ts_journal_witness.go)
	// delivery is the single ownership under which the journal is folded and
	// strategy callbacks run (hub_order_projection.go, "Delivery ownership").
	delivery hubDeliveryOwner
	// settle drives the ledger events of an embedded account (hub_roll.go)
	settle       *exacct.SettleHost
	settleOnce   sync.Once
	settleRemote *exacct.RemoteSettle // remote Hub: the delivery of the host's events (hub_settle.go)
	settleDone   chan struct{}        // closed when the remote host's retry loop has stopped
	// rolls is the roll state machine of the account (hub_roll.go, roll_state.go); its records live in the journal
	rolls    *rollspkg.RollBook
	rollOnce sync.Once
	// sendWake/sendDone/sendReady drive the asynchronous sender (hub_order_send.go); unknownLots marks the orders
	// (facade ids) whose venue outcome is unknown; unknownSince/unknownNotified bound that state in time.
	sendWake        chan struct{}
	sendDone        chan struct{}
	sendReady       bool
	acceptedSeq     map[ledger.StrategyID]uint64
	unknownLots     map[int64]bool
	UnknownSince    map[string]int64
	UnknownNotified map[string]bool
	// entryWatch are the callers waiting for the outcome of one entry, by CommandID (memory only).
	entryWatch map[string]chan string
}

func hubRandomID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// TSOrderOption adjusts a manager before it loads its journal.
type TSOrderOption func(*TSOrderMgr)

// WithJournalAudit (tests) audits every skipped journal save from the first save of the constructor on.
func WithJournalAudit() TSOrderOption { return func(m *TSOrderMgr) { m.witness.audit = true } }

func NewTSOrderMgr(deps *biz.RuntimeDeps, cfg *biz.HubOrderBridgeConfig, callback FnOdCb, opts ...TSOrderOption) (*TSOrderMgr, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// A local-account bridge reads the same account the runtime borrows; any
	// other SharedExecution/SharedOrderBridge would mean a second facade.
	localOwner := cfg.LocalAccount && deps.SharedExecution != nil && deps.SharedExecution.AccountKey() == cfg.Account
	replay := cfg.Replay
	if (deps.SharedExecution != nil && !localOwner) || (!replay && deps.SharedOrderBridge != nil) || deps.Core == nil || deps.Core.IsBacktest() != replay || deps.Orders == nil || deps.Trading == nil || deps.Clock == nil {
		return nil, errors.New("biz: Hub bridge requires isolated live/dry-run runtime dependencies (replay bridge: a backtest borrowing the bridged account)")
	}
	c := *cfg
	c.Bridge.QuoteContext = func(ctx context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		return c.Client.VisibleQuote(ctx, c.Account, id)
	}
	if !replay { // a replay keeps the declaration's own price callback (none: the quote's passive side)
		c.Bridge.DefaultLimitPrice = func(ctx context.Context, id string, side ledger.OrderSide, secs int) (float64, error) {
			return c.Client.DefaultLimitPrice(ctx, c.Account, id, side, secs)
		}
	}
	var commit tsCommitter
	if replay {
		if err := deps.SharedExecution.WithState(func(s *exacct.SharedAccount) error { s.SetReplay(true); return nil }); err != nil {
			return nil, err
		}
		c.SyncSend = true
		commit = replayCommitter{clock: deps.Clock.TimeMS}
	} else {
		jc, err := newJournalCommitter(&c)
		if err != nil {
			return nil, err
		}
		commit = jc
	}
	ctx, cancel := context.WithCancel(deps.Core.Context())
	if replay {
		// No goroutine waits on this context in a replay, and a cancellable one makes every store query arm an
		// interrupt watcher (allocations on the hot path): the replay's calls carry a context that cannot be cancelled.
		ctx, cancel = context.WithoutCancel(deps.Core.Context()), func() {}
	}
	m := &TSOrderMgr{Deps: deps, Config: c, callback: callback, Jobs: map[TSJobIdentity]*strat.StratJob{}, Pending: map[string]ledger.PendingDefinition{}, Ctx: ctx, cancel: cancel, done: make(chan struct{}), sendWake: make(chan struct{}, 1), sendDone: make(chan struct{}), unknownLots: map[int64]bool{}, UnknownSince: map[string]int64{}, UnknownNotified: map[string]bool{}, commit: commit}
	for _, opt := range opts {
		opt(m)
	}
	success := false
	defer func() {
		if !success {
			commit.release()
		}
	}()
	fresh, err := m.loadJournal(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	if err = m.claimWriters(ctx); err != nil {
		cancel()
		return nil, err
	}
	if err = m.registerPolicies(ctx, deps); err != nil {
		cancel()
		return nil, err
	}
	if m.Journal.OrderKinds == nil {
		m.Journal.OrderKinds = map[string]map[string]ledger.IntentKind{}
	}
	if m.Journal.FillTotals == nil {
		m.Journal.FillTotals = map[string]hubFillTotal{}
	}
	if err = m.saveLocked(); err == nil {
		err = m.ResumeCommands()
	}
	if err == nil {
		if fresh {
			err = m.Poll(true)
		} else {
			m.Mu.Lock()
			err = m.restoreViewsLocked()
			m.Mu.Unlock()
		}
	}
	if err != nil {
		cancel()
		return nil, err
	}
	success = true
	m.Mu.LockClean()
	m.sendReady = true
	m.Mu.Unlock()
	if commit.background() {
		goroutine.Go(m.Ctx, "orders.NewTSOrderMgr", func() { m.RunWithBotClose() })
		goroutine.Go(m.Ctx, "orders.NewTSOrderMgr#2", func() { m.sendLoop() })
		m.wakeSender()
	} else {
		// inline commit: every public call sends and polls itself, no goroutine runs
		close(m.done)
		close(m.sendDone)
	}
	bindSettleManager(m)
	return m, nil
}

// loadJournal reads the robot journal, or creates it with the writers' expected epochs on a first start. It
// reports whether the journal is new (its history is then replayed from the first event, without callbacks).
func (m *TSOrderMgr) loadJournal(ctx context.Context) (bool, error) {
	c := m.Config
	body, found, err := m.committer().read()
	fresh := !found
	if err == nil && found && (bytes.Contains(body, []byte(`"Imported":true`)) || bytes.Contains(body, []byte(`"Migrated":`))) {
		// Journals seeded by the retired shared-account checkpoint import: flatten the account and delete the journal.
		err = errors.New("biz: Hub robot journal was imported from a shared checkpoint, which is no longer supported: flatten the account (close positions, cancel pending orders) and remove the journal")
	}
	if err == nil && found {
		err = json.Unmarshal(body, &m.Journal)
		if err == nil && (m.Journal.Version != c.Bridge.Version || m.Journal.Account != c.Account || m.Journal.WriterID != c.WriterID || m.Journal.Session == "" || m.Journal.Writers == nil || m.Journal.Commands == nil || m.Journal.Lots == nil) {
			err = errors.New("biz: Hub robot journal identity mismatch")
		}
	} else if err == nil {
		m.Journal = HubOrderJournal{Version: c.Bridge.Version, Account: c.Account, WriterID: c.WriterID, EndNotifyInit: true, Writers: map[ledger.StrategyID]*hubWriter{}, Commands: map[string]*HubFrozenCommand{}, Lots: map[string]*HubProjectedLot{}}
		var first ledger.StrategyID
		for _, b := range c.Bridge.Strategies {
			expected, explicit := c.ExpectedEpoch[b.ID]
			if !explicit {
				current, e := c.Client.WriterLease(ctx, c.Account, b.ID)
				if e != nil {
					return false, e
				}
				expected = current.Epoch
			}
			m.Journal.Writers[b.ID] = &hubWriter{Expected: expected}
			if first == "" || b.ID < first {
				first = b.ID
			}
		}
		session, e := m.committer().sessionID(m.Journal.Writers[first].Expected)
		m.Journal.Session, err = session, e
		if err == nil {
			err = m.saveLocked()
		}
	}
	if err != nil {
		return false, err
	}
	m.stamp.publish(m.Journal.Serial, m.Journal.Cursor)
	return fresh, nil
}

// claimWriters claims every strategy's writer lease and checks it against what the journal remembers: a fenced
// writer or a lease that lost commands stops the robot.
func (m *TSOrderMgr) claimWriters(ctx context.Context) error {
	c := m.Config
	for _, b := range c.Bridge.Strategies {
		writer := m.Journal.Writers[b.ID]
		if writer == nil {
			return errors.New("biz: Hub journal strategy scope changed")
		}
		lease, e := c.Client.ClaimStrategyWriter(ctx, c.Account, exacct.StrategyWriterClaim{Strategy: b.ID, WriterID: c.WriterID + "/" + m.Journal.Session, ExpectedEpoch: writer.Expected})
		if e != nil {
			return e
		}
		if writer.Lease.Epoch != 0 && writer.Lease != lease {
			return errors.New("biz: Hub writer claim changed across restart")
		}
		current, e := c.Client.WriterLease(ctx, c.Account, b.ID)
		if e != nil {
			return e
		}
		if current.Epoch != lease.Epoch || current.Sequence > writer.Sequence {
			return errors.New("biz: Hub journal writer was fenced or lost commands")
		}
		writer.Lease = lease
	}
	return nil
}

// registerPolicies hands the owner this robot's loss-stop and admission policies.
func (m *TSOrderMgr) registerPolicies(ctx context.Context, deps *biz.RuntimeDeps) error {
	c := m.Config
	if policy, active, e := timeSeriesLossStop(deps); e != nil {
		return e
	} else if active {
		if e = c.Client.SetLossStopPolicy(ctx, c.Account, policy); e != nil {
			return e
		}
	}
	// Account-level admission limits are authoritative in the owner; each robot
	// registers its own under its stable writer id and the owner keeps the most
	// restrictive of all registrants (see execution/admission_policy.go).
	if e := c.Client.SetAdmissionPolicy(ctx, c.Account, c.WriterID, timeSeriesAdmissionPolicy(deps)); e != nil {
		return e
	}
	return nil
}

// tsMutex is the manager mutex. Every critical section taken with Lock may mutate the journal, so Lock marks the
// journal as possibly changed since its last persist. LockClean is for sections that provably leave the journal
// alone, or that call markDirtyLocked at each journal mutation they make: the idle poll is the one that matters.
// There is no promoted sync.Mutex method, so no acquisition can skip the mark by accident.
type tsMutex struct {
	mu sync.Mutex
	// clean is true when the persisted journal equals the in-memory one. Written under mu only.
	clean bool
	// saved: the current section saved. Whatever it mutated after that save is unmarked, so every further save of
	// the section writes. wide: the section was taken with Lock, so it may mutate anywhere and Unlock marks the
	// journal changed again after a save; a LockClean section marks each mutation itself, after any save it made.
	// Written under mu only.
	wide, saved bool
}

func (x *tsMutex) Lock() { x.mu.Lock(); x.clean, x.wide = false, true }

func (x *tsMutex) Unlock() {
	if x.saved {
		x.saved = false
		if x.wide {
			x.clean = false
		}
	}
	x.mu.Unlock()
}

func (x *tsMutex) TryLock() bool {
	if !x.mu.TryLock() {
		return false
	}
	x.clean, x.wide = false, true
	return true
}

// TryLockClean is LockClean that gives up instead of waiting.
func (x *tsMutex) TryLockClean() bool {
	if !x.mu.TryLock() {
		return false
	}
	x.wide = false
	return true
}

// LockClean acquires the mutex without marking the journal changed.
func (x *tsMutex) LockClean() { x.mu.Lock(); x.wide = false }

// markDirtyLocked records that the journal changed inside a LockClean section (m.Mu held).
func (m *TSOrderMgr) markDirtyLocked() { m.Mu.clean = false }

// saveLocked is a persist point: it makes the journal durable through the committer before a command is sent and
// before a folded event's deliveries are acted on. It always writes, whatever the marks say, so persist-before-send
// never depends on a mutation having been marked.
func (m *TSOrderMgr) saveLocked() error {
	m.saves.Add(1)
	body, err := m.committer().save(&m.Journal)
	if err != nil {
		m.Mu.clean = false // the caller may have mutated before this save: whatever it was, disk is behind until a save succeeds
		return err
	}
	if body != nil {
		m.witness.last = body // only a successful save moves the baseline the backstop compares against
	}
	m.Mu.clean, m.Mu.saved = true, true
	return nil
}

// saveIfChangedLocked is the save of a pass that usually has nothing to persist (the end of a projection page: the
// idle poll). It writes only when the journal may differ from the persisted one: the journal is mutated only under
// m.Mu, which is taken with Lock (marks it) or LockClean (marks each mutation), and only a successful save clears
// the mark. A section that saved may mutate after its save, so within it this save writes too, and a Lock section
// marks the journal changed again when it ends. An idle poll therefore marshals nothing and does no file I/O,
// except that every journalDriftEvery the skipped save marshals the journal and compares it with the last write
// (checkDriftLocked): a mutation that forgot its mark is then persisted and logged instead of staying only in memory.
// Nothing may be sent or delivered on the strength of this save alone: a step that sends or delivers calls
// saveLocked.
func (m *TSOrderMgr) saveIfChangedLocked() error {
	if m.Mu.clean && !m.Mu.saved {
		// (a section that saved before may have mutated since: its next save always writes)
		return m.checkDriftLocked() // at a bounded rate: proves the marks missed nothing, or persists and names what they missed
	}
	return m.saveLocked()
}

// JournalSaves counts the journal persist calls (marshal, write, fsync) of this manager.
func (m *TSOrderMgr) JournalSaves() int64 { return m.saves.Load() }

func (m *TSOrderMgr) RunWithBotClose() {
	defer close(m.done)
	defer m.committer().release()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var outage hubOutage
	for {
		select {
		case <-m.Ctx.Done():
			return
		case <-ticker.C:
			m.Mu.LockClean()
			started := m.started
			m.Mu.Unlock()
			if !started {
				if _, err := m.Config.Client.Snapshot(m.Ctx, m.Config.Account); err != nil && m.Ctx.Err() == nil {
					if m.degraded(err) {
						outage.failed(m.Deps.Logger(), "hub snapshot failed, will retry", err)
						continue
					}
					m.fail(err)
					return
				}
				outage.recovered(m.Deps.Logger())
				continue
			}
			if err := m.Poll(false); err != nil {
				if m.Ctx.Err() != nil {
					return
				}
				if m.degraded(err) {
					outage.failed(m.Deps.Logger(), "hub poll failed, will retry", err)
					continue
				}
				m.fail(err)
				continue
			}
			outage.recovered(m.Deps.Logger())
		}
	}
}

func (m *TSOrderMgr) fail(err error) {
	m.Mu.LockClean()
	m.lastError = err
	m.Mu.Unlock()
	m.cancel()
	if m.Deps.Core != nil {
		m.Deps.Core.Stop()
	}
}

func (m *TSOrderMgr) LastError() error { m.Mu.LockClean(); defer m.Mu.Unlock(); return m.lastError }

func (m *TSOrderMgr) CleanUp() *errs.Error {
	m.cancel()
	<-m.done
	<-m.sendDone
	m.committer().release()
	m.stopSettle()
	return nil
}

// ResumeCommands offers the unsent frozen commands, in the order of the lanes (ts_order_send.go). A synchronous
// bridge waits for each. Otherwise each is offered once and what the owner cannot take is left to the sender, so a
// failing command never delays the ones that may pass it.
func (m *TSOrderMgr) ResumeCommands() error {
	if m.Config.SyncSend {
		// The owner accepts a strategy's commands only with a strictly increasing
		// sequence, so unsent frozen commands are resent in sequence order (several
		// can be pending after exits were frozen without sending). A rebuilt edit is
		// a new command of a later round.
		offered := map[*HubFrozenCommand]bool{}
		for {
			var pending []*HubFrozenCommand
			for _, command := range m.pendingCommandsLocked() {
				if !offered[command] {
					pending = append(pending, command)
				}
			}
			if len(pending) == 0 {
				return nil
			}
			for _, command := range pending {
				offered[command] = true
				if command.Done {
					continue // superseded while an earlier one was handled
				}
				m.logResend(command)
				if err := m.sendLocked(command); err != nil && !errors.Is(err, errTSEntryRejected) && !errors.Is(err, errHubEditUnconfirmed) {
					return err
				}
			}
		}
	}
	// each command once: the wait a failure schedules ends after start
	start := m.committer().now()
	for command := m.nextCommandLocked(start); command != nil; command = m.nextCommandLocked(start) {
		m.logResend(command)
		err := m.sendLocked(command)
		if err != nil && !errors.Is(err, errTSEntryRejected) && !errors.Is(err, errHubEditUnconfirmed) && !hubRetryable(err) {
			return err
		}
		m.afterSendLocked(command, err)
		if !command.Done && m.Ctx.Err() != nil {
			return err
		}
	}
	return nil
}

// noteAcceptedLocked remembers the highest sequence the owner took from a strategy (memory only): an unsent command
// below it can no longer be accepted as it is.
func (m *TSOrderMgr) noteAcceptedLocked(command *HubFrozenCommand) {
	strategy, seq := ledger.StrategyID(""), hubCommandSequence(command)
	if command.Pending != nil {
		strategy = command.Pending.Strategy
	} else if command.Exit != nil {
		strategy = command.Exit.Strategy
	}
	if m.acceptedSeq == nil {
		m.acceptedSeq = map[ledger.StrategyID]uint64{}
	}
	m.acceptedSeq[strategy] = max(m.acceptedSeq[strategy], seq)
}

func hubCommandSequence(c *HubFrozenCommand) uint64 {
	if c.Pending != nil {
		return c.Pending.StrategySequence
	}
	if c.Exit != nil {
		return c.Exit.StrategySequence
	}
	return 0
}

// logResend records that a restart or retry resends a frozen command, so a late
// fill from an old attempt is traceable. Age is measured from the time-series
// signal time (metadata CreatedMS); it is omitted when the command carries none.
func (m *TSOrderMgr) logResend(command *HubFrozenCommand) {
	fields := []zap.Field{zap.Int64("order_id", command.OrderID)}
	kind := "exit"
	if command.Pending != nil {
		kind = string(command.Pending.Action)
		fields = append(fields, zap.String("lot", string(command.Pending.Lot)))
		if md := command.Pending.Metadata; md != nil && md.CreatedMS > 0 {
			nowMS := m.committer().now().UnixMilli()
			if m.Deps.Clock != nil {
				nowMS = m.Deps.Clock.TimeMS()
			}
			fields = append(fields, zap.Duration("age", time.Duration(nowMS-md.CreatedMS)*time.Millisecond))
		}
	} else if command.Exit != nil {
		fields = append(fields, zap.String("strategy", string(command.Exit.Strategy)))
	}
	fields = append(fields, zap.String("kind", kind))
	m.Deps.Logger().Info("hub resends a frozen command", fields...)
}

func (m *TSOrderMgr) sendLocked(command *HubFrozenCommand) error {
	m.stamp.sending.Add(1)
	results, err := m.callHub(command)
	m.stamp.sending.Add(-1)
	return m.finishSendLocked(command, results, err)
}

// callHub applies the command at the owner once; the sender offers it again. A synchronous bridge has no sender,
// so there entries and exits are retried until the hub answers. The frozen command keeps its CommandID/sequence,
// so a resend is idempotent. Edits are advisory and bounded by hubEditAttempts. It reads only the immutable command
// body, so the asynchronous sender runs it without m.mu.
func (m *TSOrderMgr) callHub(command *HubFrozenCommand) ([]exacct.TimeSeriesExitResult, error) {
	var err error
	var results []exacct.TimeSeriesExitResult
	once := !m.Config.SyncSend || command.Pending != nil && command.Pending.Action != exacct.PendingCreate
	if command.Pending != nil {
		err = m.retryHub("apply pending command", once, func() error {
			_, e := m.Config.Client.ApplyPendingCommand(m.Ctx, m.Config.Account, *command.Pending)
			return e
		})
	} else {
		err = m.retryHub("apply exit", !m.Config.SyncSend, func() (e error) {
			results, e = m.Config.Client.ApplyTimeSeriesExit(m.Ctx, m.Config.Account, *command.Exit)
			return
		})
	}
	return results, err
}

// finishSendLocked records the owner's answer of one send (m.mu held): done, refused for good, or left for a later
// send.
func (m *TSOrderMgr) finishSendLocked(command *HubFrozenCommand, results []exacct.TimeSeriesExitResult, err error) error {
	if command.Exit != nil && err == nil {
		command.Results = results
	}
	if errors.Is(err, ledger.ErrVenueMinimum) {
		m.finishCommandLocked(command, true)
		m.resolveEntryLocked(command.requestID, "venue_minimum")
		m.Deps.Logger().Warn("hub rejected a command below the venue minimum; it is dropped, not retried", zap.Int64("order_id", command.OrderID), zap.Bool("exit", command.Exit != nil))
		m.queueCommandDropLocked(command, "venue_minimum")
		if saveErr := m.saveLocked(); saveErr != nil {
			return saveErr
		}
		return errTSEntryRejected
	}
	// Only a NEW entry is dropped for the other refusals (risk/exposure/margin,
	// price tick, spot short, self-cross): the owner refused it before committing
	// anything and would refuse the same frozen command every time. An exit stays
	// fail-closed; an edit is dropped below (refusal, or hubEditAttempts failed sends).
	if code, ok := exacct.RejectionCode(err); ok && command.Pending != nil && command.Pending.Action == exacct.PendingCreate {
		m.finishCommandLocked(command, true)
		m.resolveEntryLocked(command.requestID, code)
		m.Deps.Logger().Warn("hub rejected an entry; it is dropped, not retried", zap.String("reason", code), zap.Int64("order_id", command.OrderID), zap.String("lot", string(command.Pending.Lot)))
		m.queueCommandDropLocked(command, code)
		if saveErr := m.saveLocked(); saveErr != nil {
			return saveErr
		}
		return errTSEntryRejected
	}
	if err != nil && command.Pending != nil && command.Pending.Action != exacct.PendingCreate && m.Ctx.Err() == nil {
		// An edit is never resent forever and never stops the robot; a journal
		// failure still does.
		return m.finishEditLocked(command, err)
	}
	if err != nil {
		return err
	}
	m.finishCommandLocked(command, false)
	m.noteAcceptedLocked(command)
	if command.Pending != nil && command.Pending.Action == exacct.PendingSetProtections {
		for _, action := range editedActions(command.Pending.Action, command.Edit) {
			m.editApplied(command.OrderID, action)
		}
	}
	if command.Pending != nil && command.Pending.Action == exacct.PendingCreate {
		m.resolveEntryLocked(command.requestID, "")
	}
	return m.saveLocked()
}

// hubRetryBase is the first retry wait; it doubles up to 30s.
var HubRetryBase = time.Second

// hubRetryable reports a generic hub failure (unreachable hub or a failed
// owner operation, usually an unstable exchange network) that may succeed later.
func hubRetryable(err error) bool {
	return errors.Is(err, exacct.ErrHubRequestFailed) || errors.Is(err, exacct.ErrHubOperationFailed)
}

// retryHub runs op, retrying transient hub failures with capped backoff until it
// succeeds, fails permanently or the manager stops. Skipped when once is set.
func (m *TSOrderMgr) retryHub(what string, once bool, op func() error) error {
	delay := HubRetryBase
	var waited time.Duration
	alarmed := false
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil || once || !hubRetryable(err) || m.Ctx.Err() != nil || m.committer().capabilities().FailFast {
			if alarmed && err == nil {
				botstatus.Clear(botstatus.HubDegraded, what)
			}
			return err
		}
		m.Deps.Logger().Warn("hub operation failed, retrying", zap.String("op", what), zap.Int("attempt", attempt), zap.Duration("wait", delay), zap.Error(err))
		if !alarmed && waited >= hubOutageAlarm {
			alarmed = true
			m.Deps.Logger().Error("hub operation keeps failing", zap.String("op", what), zap.Duration("waited", waited), zap.Error(err))
			botstatus.Set(botstatus.HubDegraded, what, "degraded: the order owner keeps failing ("+what+"); orders wait until it answers",
				map[string]any{"what": what})
		}
		select {
		case <-m.Ctx.Done():
			return err
		case <-time.After(delay):
		}
		waited += delay
		delay = min(delay*2, 30*time.Second)
	}
}

func (m *TSOrderMgr) nextLocked(strategy ledger.StrategyID) (string, uint64, uint64, error) {
	return m.nextSeqLocked(strategy, true)
}

// nextSeqLocked allocates the next command id and sequence. With resume it
// first retries unacknowledged frozen commands (a lost acknowledgement blocks
// newer commands); without it the caller only journals and sends nothing.
func (m *TSOrderMgr) nextSeqLocked(strategy ledger.StrategyID, resume bool) (string, uint64, uint64, error) {
	w := m.Journal.Writers[strategy]
	if w == nil || w.Sequence == ^uint64(0) {
		return "", 0, 0, errors.New("biz: Hub writer sequence unavailable")
	}
	if resume && !m.sendReady {
		// before the sender runs (start-up) the frozen commands are resent here; afterwards the sender owns them
		if err := m.ResumeCommands(); err != nil {
			return "", 0, 0, err
		}
	}
	w.Sequence++
	m.Journal.Serial++
	m.stamp.publish(m.Journal.Serial, m.Journal.Cursor)
	return fmt.Sprintf("ts/%s/%d", m.Journal.Session, m.Journal.Serial), w.Lease.Epoch, w.Sequence, nil
}

func (m *TSOrderMgr) strategy(name string) (string, biz.SharedStrategyBinding, error) {
	if name == "" && len(m.Config.Bridge.Strategies) == 1 {
		for n := range m.Config.Bridge.Strategies {
			name = n
		}
	}
	b, ok := m.Config.Bridge.Strategies[name]
	if !ok {
		return "", b, hubConfigError("biz: ambiguous Hub strategy")
	}
	return name, b, nil
}

// routeLocked decides, per instrument, whether this account may send an order: the instrument's market
// (Catalog.MarketOf) must have a broker and be traded by the account, and the account must not have refused the
// instrument when it registered its units. The refusal is typed and concerns this order only; the account and
// its other instruments keep trading.
func (m *TSOrderMgr) RouteLocked(exs *orm.Instrument) error {
	if refusal := m.Config.Refused[exs.Symbol]; refusal != nil {
		return refusal
	}
	if m.Deps.Symbols == nil || m.Deps.Markets.Len() == 0 {
		return nil
	}
	market := m.Deps.Symbols.MarketOf(exs)
	if market == nil {
		// no market lists the instrument (a runtime with one market serves it as before)
		if m.Deps.Markets.Len() == 1 {
			return nil
		}
		return errs.NewMsg(errs.CodeNotSupport, "instrument %s belongs to no market of this runtime: no trading venue", exs.Symbol)
	}
	if _, err := market.TradeExchange(); err != nil {
		return err
	}
	if account := m.Config.Account.Account; !market.TradedBy(account) && !market.TradedBy(m.Deps.DefaultAccount) {
		return errs.NewMsg(errs.CodeNotSupport, "instrument %s belongs to market %s (broker %s), which account %s does not trade", exs.Symbol, market.Label, market.TradeVenueID(), account)
	}
	return nil
}

func (m *TSOrderMgr) EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error) {
	return m.enter(exs, tf, req, nil, false)
}

func (m *TSOrderMgr) enter(exs *orm.Instrument, tf string, req *strat.EnterReq, source map[string]any, relay bool) (*ormo.InOutOrder, *errs.Error) {
	if exs == nil || req == nil {
		return nil, tsBridgeError(hubConfigError("biz: missing Hub entry"))
	}
	m.Mu.Lock()
	m.started = true
	id, err := m.enterLocked(exs, tf, req, source, relay)
	m.MarkRollDoneLocked(req, err)
	var unread hubUnread
	if errors.As(err, &unread) && m.degraded(err) {
		// without current market and account data no new entry is taken
		err = m.refuseStaleEntryLocked(exs, tf, req, err)
	}
	var refusal *tsRefusal
	if errors.As(err, &refusal) {
		m.resolveEntryLocked(req.CommandID, refusal.code)
	}
	m.Mu.Unlock()
	// Callbacks of entries dropped by this request (or by an older frozen command
	// resent on the way) run here, outside m.mu; requests they queue are flushed
	// by deliver, or by the enclosing ProcessOrders drain.
	m.deliverDropsIfFree()
	if errors.Is(err, errTSEntryRejected) {
		return nil, nil
	}
	if refusal := hubRouteRefusal(err); refusal != nil {
		// a typed per-instrument refusal: reported as it is, nothing was sent and nothing is frozen
		m.Deps.Logger().Warn("order refused: the instrument is not traded by this account", zap.String("account", m.Config.Account.Account), zap.String("symbol", exs.Symbol), zap.Error(err))
		return nil, refusal
	}
	if err == nil {
		if err = m.pollIfFree(); m.degraded(err) {
			m.Deps.Logger().Warn("hub: the order was sent; reading its state failed, the next poll folds it", zap.Error(err))
			err = nil
		}
	}
	if err != nil {
		return nil, tsBridgeError(err)
	}
	od := m.Order(id)
	if od == nil {
		m.Mu.Lock()
		for _, cmd := range m.Journal.Commands {
			if cmd.OrderID == id && cmd.Pending != nil && cmd.Pending.Metadata != nil {
				k := hubLotKey(cmd.Pending.Strategy, cmd.Pending.Lot)
				lot := m.Journal.Lots[k]
				if lot == nil {
					lot = &HubProjectedLot{Record: exacct.TimeSeriesProjectionRecord{TimeSeriesLotKey: exacct.TimeSeriesLotKey{Strategy: cmd.Pending.Strategy, Lot: cmd.Pending.Lot}, Metadata: *cmd.Pending.Metadata}, Provisional: true}
					m.Journal.Lots[k] = lot
				}

				// The returned view is transient: the journal lot is left to the event fold (it would count the
				// fill twice), and shows what the owner holds for the lot now.
				view := *lot
				if snapshot, e := m.Config.Client.Snapshot(m.Ctx, m.Config.Account); e == nil && view.Entered == 0 {
					for _, held := range snapshot.Lots {
						if held.Strategy == lot.Record.Strategy && held.ID == lot.Record.Lot && held.SignedSteps != 0 {
							view.Entered, view.EntryCost, view.EntryMS = ledger.AbsSteps(held.SignedSteps), held.CostBasis.Abs(), m.committer().now().UnixMilli()
						}
					}
				}
				od, err = m.viewLocked(&view, true)
				if err == nil {
					orders, lock := m.Deps.Orders.GetOpenODs(m.Deps.DefaultAccount)
					lock.Lock()
					orders[id] = od
					lock.Unlock()
				}
				break
			}
		}
		m.Mu.Unlock()
	}
	if err != nil {
		return nil, tsBridgeError(err)
	}
	return od, nil
}

func (m *TSOrderMgr) Order(id int64) *ormo.InOutOrder {
	ods, lock := m.Deps.Orders.GetOpenODs(m.Deps.DefaultAccount)
	lock.Lock()
	defer lock.Unlock()
	return ods[id]
}

func (m *TSOrderMgr) ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	return m.exit(pairs, "", req)
}

func (m *TSOrderMgr) exit(pairs, tf string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	if req == nil {
		return nil, tsBridgeError(hubConfigError("biz: missing Hub exit"))
	}
	m.Mu.Lock()
	m.started = true
	results, err := m.exitLocked(pairs, tf, req)
	m.Mu.Unlock()
	if errors.Is(err, errTSEntryRejected) {
		// The owner refused the reduction (below the venue minimum): the
		// position is unchanged and no order view is returned.
		return nil, nil
	}
	if err == nil {
		if err = m.Poll(false); m.degraded(err) {
			err = nil
		}
	}
	if err != nil {
		return nil, tsBridgeError(err)
	}
	var ods []*ormo.InOutOrder
	for _, r := range results {
		if od := m.Order(r.OrderID); od != nil {
			ods = append(ods, od)
		}
	}
	if len(results) == 0 {
		// the exit is applied asynchronously: the orders it targets, as they stand now
		ods = m.exitTargets(pairs, req)
	}
	return ods, nil
}

// exitTargets lists the open order views an exit request names (an order id, or symbols and a direction).
func (m *TSOrderMgr) exitTargets(pairs string, req *strat.ExitReq) []*ormo.InOutOrder {
	symbols := map[string]bool{}
	for _, symbol := range strings.Split(pairs, ",") {
		if symbol = strings.TrimSpace(symbol); symbol != "" {
			symbols[symbol] = true
		}
	}
	open, lock := m.Deps.Orders.GetOpenODs(m.Deps.DefaultAccount)
	lock.Lock()
	defer lock.Unlock()
	var out []*ormo.InOutOrder
	for _, od := range open {
		switch {
		case req.OrderID > 0 && od.ID != req.OrderID, req.OrderID == 0 && len(symbols) > 0 && !symbols[od.Symbol],
			req.Dirt == core.OdDirtLong && od.Short, req.Dirt == core.OdDirtShort && !od.Short:
			continue
		}
		if od.Status < ormo.InOutStatusFullExit {
			out = append(out, od)
		}
	}
	SortOrdersByID(out)
	return out
}

func (m *TSOrderMgr) exitLocked(pairs, tf string, req *strat.ExitReq) ([]exacct.TimeSeriesExitResult, error) {
	return m.exitLockedMode(pairs, tf, req, true)
}

// exitLockedMode is exitLocked; with send=false the exit is only frozen into the
// journal (same key, hash, CommandID and sequence as the normal path) so a
// restart resends it. A duplicate with the same hash is not frozen twice.
func (m *TSOrderMgr) exitLockedMode(pairs, tf string, req *strat.ExitReq, send bool) ([]exacct.TimeSeriesExitResult, error) {
	// A stopped robot or an unsendable older frozen command must not lose this
	// exit: it is still journaled (not sent) and the cause is returned.
	var deferred error
	if send && m.lastError != nil {
		deferred, send = m.lastError, false
	}
	name, b, err := m.strategy(req.StratName)
	if err != nil {
		return nil, err
	}
	hash, err := commandBody(struct {
		Pairs, TF string
		Request   strat.ExitReq
	}{pairs, tf, *req})
	if err != nil {
		return nil, err
	}
	key := string(b.ID) + "/exit/" + req.CommandID
	if req.CommandID != "" {
		if cmd := m.Journal.Commands[key]; cmd != nil {
			if cmd.Hash != hash {
				return nil, hubConfigError("biz: Hub exit ID reused")
			}
			if !cmd.Done && send {
				err = m.submitLocked(cmd)
			}
			if err == nil {
				err = deferred
			}
			return cmd.Results, err
		}
		if m.commandRetiredLocked(key) {
			return nil, ErrCommandRetired
		}
	}
	if send && !m.sendReady {
		if e := m.ResumeCommands(); e != nil {
			deferred, send = e, false
		}
	}
	id, epoch, seq, err := m.nextSeqLocked(b.ID, false)
	if err != nil {
		return nil, err
	}
	copy := *req
	copy.StratName = name
	if copy.OrderID > 0 {
		copy.Force = true
	}
	if copy.CommandID == "" {
		copy.CommandID = id
		key = string(b.ID) + "/exit/" + id
	}
	if copy.Limit > 0 {
		orderSymbol := ""
		if copy.OrderID > 0 {
			if od := m.Order(copy.OrderID); od != nil {
				orderSymbol = od.Symbol
			}
		}
		if tick, ok := exitTick(m.Config.Bridge.Instruments, pairs, orderSymbol); ok {
			copy.Limit = roundToTick(copy.Limit, tick)
		}
	}
	if err = m.exitDefaultStyleLocked(pairs, &copy); err != nil {
		return nil, err
	}
	command, err := BridgeTimeSeriesExitCommand(b.ID, name, pairs, tf, &copy)
	if err != nil {
		return nil, err
	}
	command.StrategyEpoch, command.StrategySequence = epoch, seq
	frozen := &HubFrozenCommand{Hash: hash, Exit: &command}
	m.Journal.Commands[key] = frozen
	if err = m.saveLocked(); err == nil && send {
		err = m.submitLocked(frozen)
	}
	if err == nil {
		err = deferred
	}
	return frozen.Results, err
}

// exitDefaultStyleLocked gives an exit that names no order type the configured default style (order_type), as the
// entry gets it. A limit style without a price takes the passive side of the quote (or the configured volume
// price) of the instrument the exit closes; an exit that spans instruments or sides has no single price and
// stays a market exit.
func (m *TSOrderMgr) exitDefaultStyleLocked(pairs string, req *strat.ExitReq) error {
	defaults := MakeRuntimeOrderConfig(m.Deps, m.Deps.DefaultAccount)
	if req.OrderType != core.OrderTypeEmpty || defaults.orderType == "" {
		return nil
	}
	style := slices.Index(core.OrderTypeEnums, defaults.orderType)
	if style < core.OrderTypeEmpty || style > core.OrderTypeLimitMaker {
		return hubConfigError("biz: unsupported configured Hub exit style")
	}
	if !core.IsLimitOrder(style) || req.Limit != 0 {
		if !core.IsLimitOrder(style) || req.Limit > 0 {
			req.OrderType = style
		}
		return nil
	}
	targets := m.exitTargets(pairs, req)
	if len(targets) == 0 {
		return nil
	}
	short, symbol := targets[0].Short, targets[0].Symbol
	for _, od := range targets[1:] {
		if od.Short != short || od.Symbol != symbol {
			return nil
		}
	}
	instrument, ok := m.Config.Bridge.Instruments[symbol]
	if !ok {
		return nil
	}
	quote, err := m.Config.Client.VisibleQuote(m.Ctx, m.Config.Account, instrument.ID)
	if m.degraded(err) {
		return m.marketExitWithoutPrice(req, symbol, err)
	}
	if err != nil {
		return err
	}
	price := quote.Ask
	if short {
		price = quote.Bid
	}
	if m.Config.Bridge.DefaultLimitPrice != nil {
		side := ledger.Sell
		if short {
			side = ledger.Buy
		}
		value, err := m.Config.Bridge.DefaultLimitPrice(m.Ctx, instrument.ID, side, defaults.limitVolSecs)
		if m.degraded(err) {
			return m.marketExitWithoutPrice(req, symbol, err)
		}
		if err != nil {
			return err
		}
		if value <= 0 {
			return errors.New("biz: execution default exit limit price unavailable")
		}
		price = dnum.NewFromFloat(value)
	}
	if tick, ok := exitTick(m.Config.Bridge.Instruments, pairs, symbol); ok {
		req.Limit = roundToTick(price.InexactFloat64(), tick)
	} else {
		req.Limit = price.InexactFloat64()
	}
	req.OrderType = style
	return nil
}

func (m *TSOrderMgr) ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	if od == nil || req == nil {
		return nil, tsBridgeError(hubConfigError("biz: missing Hub exit order"))
	}
	copy := *req
	copy.OrderID = od.ID
	copy.StratName = od.Strategy
	ods, err := m.exit(od.Symbol, od.Timeframe, &copy)
	if len(ods) > 0 {
		return ods[0], err
	}
	return nil, err
}

func (m *TSOrderMgr) ExitAndFill(ods []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
	rollExit := req != nil && (req.Tag == core.ExitTagRoll || req.Tag == core.ExitTagExpiryGuard)
	if req != nil && req.Tag == core.ExitTagRoll {
		// the entry leg that follows is recorded before the old leg is sent
		if err := m.NoteRollExits(ods); err != nil {
			return tsBridgeError(err)
		}
	}
	for _, od := range ods {
		exit := req
		if rollExit && req.CommandID == "" && od != nil {
			// a roll or expiry exit replayed after a restart, or repeated by the next bar while the Hub
			// still works on it, is the same command
			copy := *req
			copy.CommandID = strat.RollExitCommandID(req.Tag, od.ID)
			exit = &copy
		}
		if _, err := m.ExitOrder(od, exit); err != nil {
			return err
		}
	}
	return nil
}

// RelayOrders re-enters the unfinished remainder of each order as a fresh entry with a new identity. Only a
// committer with the Relay capability (replay) allows it; a live owner needs an explicit takeover policy.
func (m *TSOrderMgr) RelayOrders(ods []*ormo.InOutOrder) *errs.Error {
	if len(ods) > 0 && !m.committer().capabilities().Relay {
		return tsBridgeError(hubConfigError("biz: Hub relay requires explicit execution takeover policy"))
	}
	for _, source := range ods {
		if source == nil || source.IOrder == nil || source.Enter == nil {
			return tsBridgeError(hubConfigError("biz: incomplete relay source"))
		}
		amount := source.Enter.Amount
		if source.Exit != nil {
			amount -= source.Exit.Filled
		}
		if amount <= 0 {
			continue
		}
		style := slices.Index(core.OrderTypeEnums, source.Enter.OrderType)
		if style < core.OrderTypeEmpty || style > core.OrderTypeLimitMaker {
			return tsBridgeError(hubConfigError("biz: unsupported relay order style"))
		}
		req := &strat.EnterReq{CommandID: fmt.Sprintf("relay/%d/%d", source.TaskID, source.ID), Tag: source.EnterTag, StratName: source.Strategy, Short: source.Short, Amount: amount, Leverage: source.Leverage, OrderType: style, Stop: source.Stop, OCOGroup: source.OCOGroup}
		if core.IsLimitOrder(style) {
			req.Limit = source.Enter.Price
		}
		if trigger := source.GetStopLoss(); trigger != nil && trigger.ExitTrigger != nil {
			req.StopLoss, req.StopLossLimit, req.StopLossRate, req.StopLossTag = trigger.Price, trigger.Limit, trigger.Rate, trigger.Tag
		}
		if ladder := source.GetTakeProfits(); ladder != nil && len(ladder.Rungs) > 0 {
			for _, r := range ladder.Rungs {
				if r == nil || r.Done {
					continue
				}
				req.TakeProfits = append(req.TakeProfits, strat.TakeProfitTarget{
					Price: r.Price, Val: r.Val, Rate: r.Rate, Limit: r.Limit,
					ExitRate: r.ExitRate, MoveSLToBreakeven: r.MoveSLToBreakeven, Tag: r.Tag,
				})
			}
		} else if trigger := source.GetTakeProfit(); trigger != nil && trigger.ExitTrigger != nil {
			req.TakeProfit, req.TakeProfitLimit, req.TakeProfitRate, req.TakeProfitTag = trigger.Price, trigger.Limit, trigger.Rate, trigger.Tag
		}
		req.CallbackPct, req.ActivationPrice = source.GetInfoFloat64(ormo.OdInfoCallbackPct), source.GetInfoFloat64(ormo.OdInfoActivePrice)
		info := map[string]any{}
		for key, value := range source.Info {
			if !strings.HasPrefix(key, "shared_") && !strings.HasPrefix(key, "review_") {
				info[key] = value
			}
		}
		if _, err := m.enter(&orm.Instrument{ID: int32(source.Sid), Symbol: source.Symbol}, source.Timeframe, req, info, true); err != nil {
			return err
		}
	}
	return nil
}

func (m *TSOrderMgr) UpdateByDataSeries(open []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	m.stopsUnwatched(open, evt, btime.UTCStamp())
	if err := m.observeLedgerBar(evt); err != nil && !m.degraded(err) {
		return tsBridgeError(err)
	}
	m.Mu.LockClean() // the marks are memory only
	m.started = true
	if evt != nil && !evt.IsWarmUp {
		// The bar close is the mark of open views; the poll below rebuilds them.
		if closeVal, err := evt.CloseValue(); err == nil && closeVal > 0 {
			if m.marks == nil {
				m.marks = map[string]float64{}
			}
			m.marks[evt.Symbol()] = closeVal
		}
	}
	m.Mu.Unlock()
	if m.Config.Replay && evt != nil {
		if err := m.advanceReplay(evt); err != nil {
			return tsBridgeError(err)
		}
	} else if m.Config.LocalAccount && evt != nil && evt.Closed && !evt.IsWarmUp {
		// No Hub host observes this robot's feeds: persist the closed bar so
		// StopBars expiry advances (a replay account is advanced by the simulated clock instead).
		if observer, ok := m.Config.Client.(interface {
			ObservePendingFeed(context.Context, ledger.AccountKey, exacct.PendingFeedObservation) (bool, error)
		}); ok {
			if _, err := observer.ObservePendingFeed(m.Ctx, m.Config.Account, exacct.PendingFeedObservation{
				Feed: ledger.PendingFeedID(tsFeedKey(evt.Sid, evt.TimeFrame)), EndMS: evt.EndMS, Closed: true,
			}); err != nil && !m.degraded(err) {
				return tsBridgeError(err)
			}
		}
	}
	if err := m.Poll(false); err != nil && !m.degraded(err) {
		return tsBridgeError(err)
	}
	return nil
}

func (m *TSOrderMgr) OnEnvEnd(row *orm.DataSeries) *errs.Error {
	if row == nil || row.IsWarmUp {
		return nil
	}
	exs := orm.ResolveSeriesExSymbolWithSymbolState(m.Deps.Symbols, row)
	if exs == nil || exs.Symbol == "" {
		return tsBridgeError(errors.New("biz: Hub environment end requires resolved symbol"))
	}
	// A symbol this robot holds nothing on has nothing to close: no command is sent, so the end of an unrelated
	// instrument neither reaches the owner nor makes it evaluate other lots' protections.
	m.Mu.LockClean()
	holds := len(m.unknownLots) > 0
	for _, lot := range m.Journal.Lots {
		if lot.Record.Metadata.Symbol == exs.Symbol && !lot.Terminal {
			holds = true
			break
		}
	}
	m.Mu.Unlock()
	if !holds {
		return nil
	}
	for name := range m.Config.Bridge.Strategies {
		if _, err := m.exit(exs.Symbol, "", &strat.ExitReq{StratName: name, Tag: core.ExitTagEnvEnd, Dirt: core.OdDirtBoth}); err != nil {
			return err
		}
	}
	return nil
}

func (m *TSOrderMgr) BindJobs(jobs []*strat.StratJob) error {
	if err := m.CheckContinuous(jobs); err != nil {
		return err
	}
	pending := map[TSJobIdentity]*strat.StratJob{}
	for _, j := range jobs {
		if j == nil || j.Strat == nil || j.Ins == nil || j.TimeFrame == "" {
			return hubConfigError("biz: incomplete Hub job")
		}
		if _, ok := m.Config.Bridge.Strategies[j.Strat.Name]; !ok {
			return hubConfigError("biz: unknown Hub job strategy")
		}
		key := TSJobIdentity{j.Strat.Name, j.Ins.Symbol, j.TimeFrame}
		if pending[key] != nil {
			return hubConfigError("biz: duplicate Hub job")
		}
		pending[key] = j
	}
	m.Mu.LockClean()
	for key, j := range pending {
		m.Jobs[key] = j
	}
	m.started = true
	m.publishJobsLocked()
	m.Mu.Unlock()
	if err := m.Poll(false); err != nil && !m.degraded(err) {
		return err
	}
	return nil
}

func (m *TSOrderMgr) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if job == nil || !engine.Of(job).BeginOrderProcessing() {
		return nil, nil, nil
	}
	finished := false
	defer func() {
		if !finished {
			engine.Of(job).EndOrderProcessing()
		}
	}()
	if job.Strat != nil && job.Ins != nil {
		m.Mu.LockClean()
		m.Jobs[TSJobIdentity{job.Strat.Name, job.Ins.Symbol, job.TimeFrame}] = job
		m.started = true
		m.Mu.Unlock()
		if err := m.Poll(false); m.degraded(err) {
			// stale views do not stop the queued requests: each entry reads the owner again, exits are journaled
			m.Deps.Logger().Warn("hub: order state could not be read before processing orders", zap.Error(err))
		} else if err != nil {
			m.salvageQueued(job, nil, nil)
			return nil, nil, tsBridgeError(err)
		}
	}
	var entries, exits []*ormo.InOutOrder
	// Orders live on actual contracts: a job on a continuous instrument trades the contract in effect, signals
	// for it and exits on every contract it holds (hub_roll.go).
	exs, source, pairs := hubJobTarget(job)
	// A request the owner could not take for now does not hold back the ones behind it: an exit must not wait
	// for a failed entry. The first such failure is reported once the queue is drained.
	var held *errs.Error
	for {
		ent, ext := engine.Of(job).DrainOrderRequests()
		if len(ent) == 0 && len(ext) == 0 {
			if engine.Of(job).FinishOrderProcessing() {
				finished = true
				break
			}
			continue
		}
		if exs == nil {
			// a continuous instrument without a contract in effect cannot trade; the requests are dropped
			m.noteUnprocessed(job, job.Ins, ent)
			return entries, exits, errs.NewMsg(core.ErrInvalidSymbol, "continuous instrument %s has no contract in effect", job.Ins.Symbol)
		}
		for i, r := range ent {
			copy := *r
			if copy.StratName == "" && job.Strat != nil {
				copy.StratName = job.Strat.Name
			}
			od, err := m.enter(exs, job.TimeFrame, &copy, source, false)
			if err != nil && m.degraded(err) {
				held = cmp.Or(held, err)
			} else if err != nil {
				m.salvageQueued(job, ent[i+1:], ext)
				return entries, exits, err
			}
			if od != nil {
				entries = append(entries, od)
			}
		}
		for i, r := range ext {
			copy := *r
			if copy.StratName == "" && job.Strat != nil {
				copy.StratName = job.Strat.Name
			}
			ods, err := m.exit(pairs, job.TimeFrame, &copy)
			if err != nil && m.degraded(err) {
				held = cmp.Or(held, err)
			} else if err != nil {
				m.salvageQueued(job, nil, ext[i+1:])
				return entries, exits, err
			}
			exits = append(exits, ods...)
		}
	}
	return entries, exits, held
}

// noteUnprocessed records the queued entries that are dropped unsent.
func (m *TSOrderMgr) noteUnprocessed(job *strat.StratJob, exs *orm.Instrument, ent []*strat.EnterReq) {
	state := m.Deps.Strategies
	if state == nil || !state.RecordsRefusals() {
		return
	}
	if exs == nil {
		exs = job.Ins
	}
	for _, r := range ent {
		if r == nil {
			continue
		}
		req := *r
		if req.StratName == "" && job.Strat != nil {
			req.StratName = job.Strat.Name
		}
		m.noteDroppedEntry(state, exs, job.TimeFrame, &req, refusal.NotProcessed, "an earlier request of the job failed")
	}
}

// salvageQueued runs when ProcessOrders fails. The request that failed is
// already journaled (or never was and is the caller's error); every other
// request the strategy queued (the unprocessed rest of the drained batch plus
// anything still queued) was already acknowledged to the strategy, so exits are
// frozen into the journal without sending and a restart resends them. Entries
// are dropped with a warning: a fresh entry after a failure would be stale.
func (m *TSOrderMgr) salvageQueued(job *strat.StratJob, ent []*strat.EnterReq, ext []*strat.ExitReq) {
	qe, qx := engine.Of(job).DrainOrderRequests()
	ent, ext = append(ent, qe...), append(ext, qx...)
	exs, _, _ := hubJobTarget(job)
	m.noteUnprocessed(job, exs, ent)
	for _, r := range ent {
		if r == nil {
			continue
		}
		m.Mu.Lock()
		m.resolveEntryLocked(r.CommandID, "order_processing_failed")
		m.Mu.Unlock()
		m.Deps.Logger().Warn("hub dropped a queued entry after an order processing failure",
			zap.String("strategy", r.StratName), zap.String("tag", r.Tag), zap.String("command_id", r.CommandID))
	}
	if len(ext) == 0 || job.Ins == nil {
		return
	}
	m.Mu.Lock()
	defer m.Mu.Unlock()
	for _, r := range ext {
		if r == nil {
			continue
		}
		copy := *r
		if copy.StratName == "" && job.Strat != nil {
			copy.StratName = job.Strat.Name
		}
		_, _, pairs := hubJobTarget(job)
		if _, err := m.exitLockedMode(pairs, job.TimeFrame, &copy, false); err != nil {
			m.Deps.Logger().Error("hub could not journal a queued exit after an order processing failure",
				zap.String("strategy", copy.StratName), zap.String("tag", copy.Tag), zap.String("command_id", copy.CommandID), zap.Error(err))
			continue
		}
		m.Deps.Logger().Warn("hub froze a queued exit without sending after an order processing failure; it is resent on restart",
			zap.String("strategy", copy.StratName), zap.String("tag", copy.Tag), zap.String("command_id", copy.CommandID))
	}
}

// hubRouteRefusal returns the typed refusal of an order whose instrument this account does not trade: a market
// without a broker or of another broker (errs.CodeNotSupport) or an instrument the ledger does not support
// (*ledger.UnsupportedError, reported as errs.CodeNotSupport with the cause attached). nil for anything else.
func hubRouteRefusal(err error) *errs.Error {
	if err == nil {
		return nil
	}
	var typed *errs.Error
	if errors.As(err, &typed) && typed.Code == errs.CodeNotSupport {
		return typed
	}
	if errors.Is(err, ledger.ErrUnsupported) {
		return errs.New(errs.CodeNotSupport, err)
	}
	return nil
}
