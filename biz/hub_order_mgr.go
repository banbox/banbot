package biz

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// HubOrderBridgeConfig contains a remote command port, never an account owner,
// private exchange adapter, or execution ledger. StatePath is a private robot
// outbox/projection journal; the Hub remains the only execution authority.
type HubOrderBridgeConfig struct {
	Client        execution.HubPort
	Account       execution.AccountKey
	Bridge        SharedOrderBridgeConfig
	WriterID      string
	ExpectedEpoch map[execution.StrategyID]uint64
	StatePath     string
	// LocalAccount marks a bridge whose Client is an in-process execution.LocalHubPort
	// serving the SAME account this runtime already borrows as SharedExecution
	// (biz.HubOrderMgr on an embedded account, execution.EmbeddedHub). It is the only case in which a
	// Hub bridge may coexist with SharedExecution; no SharedOrderMgr is built.
	// Nobody else observes public feeds then, so this manager forwards closed
	// bars to the account itself (UpdateByDataSeries).
	LocalAccount bool
	// Refused lists, by symbol, the instruments this account does not trade, each with the typed reason an
	// order on it is answered with: an instrument of a market another broker (or no broker) trades
	// (errs.CodeNotSupport), or one the account ledger cannot carry (*execution.UnsupportedError).
	Refused map[string]error
	// SyncSend makes a strategy call wait for the owner's answer instead of handing the frozen command to the
	// asynchronous sender (hub_order_send.go). It exists for deterministic harnesses; a live runtime never sets it.
	SyncSend bool
}

func (c *HubOrderBridgeConfig) Validate() error {
	if c == nil || hubPortNil(c.Client) || c.WriterID == "" || !filepath.IsAbs(c.StatePath) {
		return errors.New("biz: incomplete Hub order bridge")
	}
	if c.LocalAccount {
		if _, ok := c.Client.(*execution.LocalHubPort); !ok {
			return errors.New("biz: local-account Hub bridge requires an in-process Hub port")
		}
	}
	if err := c.Account.Validate(); err != nil {
		return err
	}
	b := c.Bridge
	b.QuoteContext = func(context.Context, string, int64) (execution.VisibleQuote, error) {
		return execution.VisibleQuote{}, nil
	}
	return b.Validate()
}

type hubWriter struct {
	Expected uint64
	Lease    execution.StrategyWriterLease
	Sequence uint64
}
type hubFrozenCommand struct {
	Hash    string
	Pending *execution.PendingCommand
	Exit    *execution.TimeSeriesExitCommand
	OrderID int64
	Results []execution.TimeSeriesExitResult
	Done    bool
	// Rejected marks a command the owner refused before committing anything.
	// It is finished: resending it unchanged would be refused forever.
	Rejected bool `json:",omitempty"`
	// Attempts counts the failed sends of an edit command (see sendLocked).
	Attempts int `json:",omitempty"`
	// Imported marks a command carried over from the legacy SharedOrderMgr
	// checkpoint (hub_order_legacy_import.go). It is finished history: a retry
	// with the same ID replays OrderIDs without comparing hashes (the facades
	// hash different encodings) and without sending, and resumeCommands never
	// resends it. OrderIDs are the legacy record's orders.
	Imported bool    `json:",omitempty"`
	OrderIDs []int64 `json:",omitempty"`

	// Memory only: the asynchronous sender (hub_order_send.go) is applying the command, how often the owner
	// could not take it, when it is offered again, and the admission state to give back if the entry is refused.
	inflight      bool
	sendFails     int
	retryAt       time.Time
	prevAdmission *sharedEntryAdmission
}
type hubOrderJournal struct {
	OrderKinds        map[string]map[string]execution.IntentKind
	FillTotals        map[string]hubFillTotal
	PendingDeliveries []hubOrderDelivery
	// EntryDrops is the outbox of OdChgExitFill callbacks for entry requests the
	// manager dropped (hub_order_entry_end.go). EndNotifyInit marks a journal
	// whose already-ended unfilled lots were seen once (see poll).
	EntryDrops    []hubOrderDelivery `json:",omitempty"`
	EndNotifyInit bool               `json:",omitempty"`
	Admission     sharedEntryAdmission

	Version           string
	Account           execution.AccountKey
	WriterID, Session string
	Serial            int64
	Writers           map[execution.StrategyID]*hubWriter
	Commands          map[string]*hubFrozenCommand
	Cursor            int64
	Lots              map[string]*hubProjectedLot
	// Plans/Followups hold the robot-side take-profit ladder and OCO state
	// (hub_order_ladder.go). Additive: journals without them load unchanged.
	Plans     map[string]*hubLotPlan  `json:",omitempty"`
	Followups map[string]*hubFollowup `json:",omitempty"`
	// Migrated records the one-time import of the SharedOrderMgr checkpoint
	// (hub_order_legacy_import.go). Additive and informational.
	Migrated *hubLegacyMigration `json:",omitempty"`
	// RollIntents are the entry legs of positions closed at a contract roll, recorded before the old leg is
	// sent (hub_roll.go): a restart between the two legs places the missing one, once.
	RollIntents map[string]*hubRollIntent `json:",omitempty"`
}

type HubOrderMgr struct {
	deps     *RuntimeDeps
	config   HubOrderBridgeConfig
	callback FnOdCb
	mu       sync.Mutex
	journal  hubOrderJournal
	jobs     map[sharedJobIdentity]*strat.StratJob
	archiver orderArchiver
	pending  map[string]execution.PendingDefinition
	backoff  map[string]*hubBackoff // per-lot follow-up retry state, memory only
	// takeoverWarned dedupes takeover warnings; memory only.
	takeoverWarned map[string]bool
	// marks: last price per symbol seen by UpdateByDataSeries (mark for the
	// profit fields of open views). infoMu guards infoStage/infoWarned, the
	// staging area of strategy SetInfo writes (see hub_order_view_state.go); it is
	// never held together with, or waited for under, mu.
	marks      map[string]float64
	infoMu     sync.Mutex
	infoStage  map[int64]map[string]hubInfoWrite
	infoWarned map[string]bool
	lastError  error
	started    bool
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	lockFile   *os.File
	// delivery is the single ownership under which the journal is folded and
	// strategy callbacks run (hub_order_projection.go, "Delivery ownership").
	delivery hubDeliveryOwner
	// settle drives the ledger events of an embedded account (hub_roll.go)
	settle       *execution.SettleHost
	settleOnce   sync.Once
	settleRemote *execution.RemoteSettle // remote Hub: the delivery of the host's events (hub_settle.go)
	settleDone   chan struct{}           // closed when the remote host's retry loop has stopped
	// rolls is the roll state machine of the account (hub_roll.go, roll_state.go); its records live in the journal
	rolls    *rollBook
	rollOnce sync.Once
	// sendWake/sendDone/sendReady drive the asynchronous sender (hub_order_send.go); unknownLots marks the orders
	// (facade ids) whose venue outcome is unknown; unknownSince/unknownNotified bound that state in time.
	sendWake        chan struct{}
	sendDone        chan struct{}
	sendReady       bool
	unknownLots     map[int64]bool
	unknownSince    map[string]int64
	unknownNotified map[string]bool
}

func hubRandomID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func NewHubOrderMgr(deps *RuntimeDeps, cfg *HubOrderBridgeConfig, callback FnOdCb) (*HubOrderMgr, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// A local-account bridge reads the same account the runtime borrows; any
	// other SharedExecution/SharedOrderBridge would mean a second facade.
	localOwner := cfg.LocalAccount && deps.SharedExecution != nil && deps.SharedExecution.AccountKey() == cfg.Account
	if (deps.SharedExecution != nil && !localOwner) || deps.SharedOrderBridge != nil || deps.Core == nil || deps.Core.IsBacktest() || deps.Orders == nil || deps.Trading == nil || deps.Clock == nil {
		return nil, errors.New("biz: Hub bridge requires isolated live/dry-run runtime dependencies")
	}
	c := *cfg
	c.Bridge.QuoteContext = func(ctx context.Context, id string, _ int64) (execution.VisibleQuote, error) {
		return c.Client.VisibleQuote(ctx, c.Account, id)
	}
	c.Bridge.DefaultLimitPrice = func(ctx context.Context, id string, side execution.OrderSide, secs int) (float64, error) {
		return c.Client.DefaultLimitPrice(ctx, c.Account, id, side, secs)
	}
	ctx, cancel := context.WithCancel(deps.Core.Context())
	m := &HubOrderMgr{deps: deps, config: c, callback: callback, jobs: map[sharedJobIdentity]*strat.StratJob{}, pending: map[string]execution.PendingDefinition{}, ctx: ctx, cancel: cancel, done: make(chan struct{}), sendWake: make(chan struct{}, 1), sendDone: make(chan struct{}), unknownLots: map[int64]bool{}, unknownSince: map[string]int64{}, unknownNotified: map[string]bool{}}
	if err := os.MkdirAll(filepath.Dir(c.StatePath), 0700); err != nil {
		cancel()
		return nil, err
	}
	lock, err := os.OpenFile(c.StatePath+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		cancel()
		return nil, err
	}
	if err = lockHubJournal(lock); err != nil {
		lock.Close()
		cancel()
		return nil, fmt.Errorf("biz: Hub robot journal already in use: %w", err)
	}
	m.lockFile = lock
	success := false
	defer func() {
		if !success {
			unlockHubJournal(lock)
			lock.Close()
		}
	}()
	body, err := os.ReadFile(c.StatePath)
	fresh := errors.Is(err, os.ErrNotExist)
	if err == nil {
		err = json.Unmarshal(body, &m.journal)
		if err == nil && (m.journal.Version != c.Bridge.Version || m.journal.Account != c.Account || m.journal.WriterID != c.WriterID || m.journal.Session == "" || m.journal.Writers == nil || m.journal.Commands == nil || m.journal.Lots == nil) {
			err = errors.New("biz: Hub robot journal identity mismatch")
		}
	} else if errors.Is(err, os.ErrNotExist) {
		session, e := hubRandomID()
		err = e
		m.journal = hubOrderJournal{Version: c.Bridge.Version, Account: c.Account, WriterID: c.WriterID, Session: session, EndNotifyInit: true, Writers: map[execution.StrategyID]*hubWriter{}, Commands: map[string]*hubFrozenCommand{}, Lots: map[string]*hubProjectedLot{}}
		for _, b := range c.Bridge.Strategies {
			expected, explicit := c.ExpectedEpoch[b.ID]
			if !explicit {
				current, e := c.Client.WriterLease(ctx, c.Account, b.ID)
				if e != nil {
					cancel()
					return nil, e
				}
				expected = current.Epoch
			}
			m.journal.Writers[b.ID] = &hubWriter{Expected: expected}
		}
		if err == nil {
			// First start of an embedded account: import the legacy facade state
			// before the journal exists on disk (see hub_order_legacy_import.go).
			err = m.importLegacyCheckpoint(ctx)
		}
		if err == nil {
			err = m.saveLocked()
		}
	}
	if err != nil {
		cancel()
		return nil, err
	}
	for _, b := range c.Bridge.Strategies {
		writer := m.journal.Writers[b.ID]
		if writer == nil {
			cancel()
			return nil, errors.New("biz: Hub journal strategy scope changed")
		}
		lease, e := c.Client.ClaimStrategyWriter(ctx, c.Account, execution.StrategyWriterClaim{Strategy: b.ID, WriterID: c.WriterID + "/" + m.journal.Session, ExpectedEpoch: writer.Expected})
		if e != nil {
			cancel()
			return nil, e
		}
		if writer.Lease.Epoch != 0 && writer.Lease != lease {
			cancel()
			return nil, errors.New("biz: Hub writer claim changed across restart")
		}
		current, e := c.Client.WriterLease(ctx, c.Account, b.ID)
		if e != nil {
			cancel()
			return nil, e
		}
		if current.Epoch != lease.Epoch || current.Sequence > writer.Sequence {
			cancel()
			return nil, errors.New("biz: Hub journal writer was fenced or lost commands")
		}
		writer.Lease = lease
	}
	if policy, active, e := timeSeriesLossStop(deps); e != nil {
		cancel()
		return nil, e
	} else if active {
		if e = c.Client.SetLossStopPolicy(ctx, c.Account, policy); e != nil {
			cancel()
			return nil, e
		}
	}
	// Account-level admission limits are authoritative in the owner; each robot
	// registers its own under its stable writer id and the owner keeps the most
	// restrictive of all registrants (see execution/admission_policy.go).
	if e := c.Client.SetAdmissionPolicy(ctx, c.Account, c.WriterID, timeSeriesAdmissionPolicy(deps)); e != nil {
		cancel()
		return nil, e
	}
	if m.journal.OrderKinds == nil {
		m.journal.OrderKinds = map[string]map[string]execution.IntentKind{}
	}
	if m.journal.FillTotals == nil {
		m.journal.FillTotals = map[string]hubFillTotal{}
	}
	if err = m.saveLocked(); err == nil {
		err = m.resumeCommands()
	}
	if err == nil {
		if fresh {
			err = m.poll(true)
		} else {
			m.mu.Lock()
			err = m.restoreViewsLocked()
			m.mu.Unlock()
		}
	}
	if err != nil {
		cancel()
		return nil, err
	}
	success = true
	m.mu.Lock()
	m.sendReady = true
	m.mu.Unlock()
	go m.run()
	go m.sendLoop()
	m.wakeSender()
	bindSettleManager(m)
	return m, nil
}

func (m *HubOrderMgr) saveLocked() error {
	body, err := json.Marshal(m.journal)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(m.config.StatePath), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(m.config.StatePath), ".hub-robot-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(body)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(name, m.config.StatePath)
	}
	if err == nil {
		var dir *os.File
		dir, err = os.Open(filepath.Dir(name))
		if err == nil {
			err = dir.Sync()
			dir.Close()
		}
	}
	return err
}
func (m *HubOrderMgr) run() {
	defer close(m.done)
	defer func() {
		if m.lockFile != nil {
			unlockHubJournal(m.lockFile)
			m.lockFile.Close()
		}
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.mu.Lock()
			started := m.started
			m.mu.Unlock()
			if !started {
				if _, err := m.config.Client.Snapshot(m.ctx, m.config.Account); err != nil && m.ctx.Err() == nil {
					if hubRetryable(err) {
						m.deps.Logger().Warn("hub snapshot failed, will retry", zap.Error(err))
						continue
					}
					m.fail(err)
					return
				}
				continue
			}
			if err := m.poll(false); err != nil {
				if m.ctx.Err() != nil {
					return
				}
				if hubRetryable(err) {
					m.deps.Logger().Warn("hub poll failed, will retry", zap.Error(err))
					continue
				}
				m.fail(err)
			}
		}
	}
}
func (m *HubOrderMgr) fail(err error) {
	m.mu.Lock()
	m.lastError = err
	m.mu.Unlock()
	m.cancel()
	if m.deps.Core != nil {
		m.deps.Core.Stop()
	}
}
func (m *HubOrderMgr) LastError() error { m.mu.Lock(); defer m.mu.Unlock(); return m.lastError }

func (m *HubOrderMgr) CleanUp() *errs.Error {
	m.cancel()
	<-m.done
	<-m.sendDone
	m.stopSettle()
	return nil
}

func (m *HubOrderMgr) resumeCommands() error {
	// The owner accepts a strategy's commands only with a strictly increasing
	// sequence, so unsent frozen commands are resent in sequence order (several
	// can be pending after exits were frozen without sending).
	pending := make([]*hubFrozenCommand, 0, len(m.journal.Commands))
	for _, command := range m.journal.Commands {
		if !command.Done && !command.Imported {
			pending = append(pending, command)
		}
	}
	sort.SliceStable(pending, func(i, j int) bool { return hubCommandSequence(pending[i]) < hubCommandSequence(pending[j]) })
	for _, command := range pending {
		m.logResend(command)
		if err := m.sendLocked(command); err != nil && !errors.Is(err, errSharedEntryRejected) && !errors.Is(err, errHubEditUnconfirmed) {
			return err
		}
	}
	return nil
}

func hubCommandSequence(c *hubFrozenCommand) uint64 {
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
func (m *HubOrderMgr) logResend(command *hubFrozenCommand) {
	fields := []zap.Field{zap.Int64("order_id", command.OrderID)}
	kind := "exit"
	if command.Pending != nil {
		kind = string(command.Pending.Action)
		fields = append(fields, zap.String("lot", string(command.Pending.Lot)))
		if md := command.Pending.Metadata; md != nil && md.CreatedMS > 0 {
			nowMS := time.Now().UnixMilli()
			if m.deps.Clock != nil {
				nowMS = m.deps.Clock.TimeMS()
			}
			fields = append(fields, zap.Duration("age", time.Duration(nowMS-md.CreatedMS)*time.Millisecond))
		}
	} else if command.Exit != nil {
		fields = append(fields, zap.String("strategy", string(command.Exit.Strategy)))
	}
	fields = append(fields, zap.String("kind", kind))
	m.deps.Logger().Info("hub resends a frozen command", fields...)
}
func (m *HubOrderMgr) sendLocked(command *hubFrozenCommand) error {
	results, err := m.callHub(command)
	return m.finishSendLocked(command, results, err)
}

// callHub applies the command at the owner. Entries and exits are retried until the hub answers: the frozen
// command keeps its CommandID/sequence, so a resend is idempotent. Edits are advisory and bounded by
// hubEditAttempts instead. It reads only the immutable command body, so the asynchronous sender runs it without
// m.mu.
func (m *HubOrderMgr) callHub(command *hubFrozenCommand) ([]execution.TimeSeriesExitResult, error) {
	var err error
	var results []execution.TimeSeriesExitResult
	advisory := command.Pending != nil && command.Pending.Action != execution.PendingCreate
	if command.Pending != nil {
		err = m.retryHub("apply pending command", advisory, func() error {
			_, e := m.config.Client.ApplyPendingCommand(m.ctx, m.config.Account, *command.Pending)
			return e
		})
	} else {
		err = m.retryHub("apply exit", false, func() (e error) {
			results, e = m.config.Client.ApplyTimeSeriesExit(m.ctx, m.config.Account, *command.Exit)
			return
		})
	}
	return results, err
}

// finishSendLocked records the owner's answer of one send (m.mu held): done, refused for good, or left for a later
// send.
func (m *HubOrderMgr) finishSendLocked(command *hubFrozenCommand, results []execution.TimeSeriesExitResult, err error) error {
	if command.Exit != nil && err == nil {
		command.Results = results
	}
	if errors.Is(err, execution.ErrVenueMinimum) {
		command.Done, command.Rejected = true, true
		m.deps.Logger().Warn("hub rejected a command below the venue minimum; it is dropped, not retried", zap.Int64("order_id", command.OrderID), zap.Bool("exit", command.Exit != nil))
		m.queueCommandDropLocked(command, "venue_minimum")
		if saveErr := m.saveLocked(); saveErr != nil {
			return saveErr
		}
		return errSharedEntryRejected
	}
	// Only a NEW entry is dropped for the other refusals (risk/exposure/margin,
	// price tick, spot short, self-cross): the owner refused it before committing
	// anything and would refuse the same frozen command every time. An exit stays
	// fail-closed; an edit is dropped below (refusal, or hubEditAttempts failed sends).
	if code, ok := execution.RejectionCode(err); ok && command.Pending != nil && command.Pending.Action == execution.PendingCreate {
		command.Done, command.Rejected = true, true
		m.deps.Logger().Warn("hub rejected an entry; it is dropped, not retried", zap.String("reason", code), zap.Int64("order_id", command.OrderID), zap.String("lot", string(command.Pending.Lot)))
		m.queueCommandDropLocked(command, code)
		if saveErr := m.saveLocked(); saveErr != nil {
			return saveErr
		}
		return errSharedEntryRejected
	}
	if err != nil && command.Pending != nil && command.Pending.Action != execution.PendingCreate && m.ctx.Err() == nil {
		// An edit is advisory: the owner refused it (typed rejection, or a stale
		// revision / vanished lot that arrives as a generic failure) or could not
		// be reached. It is never resent forever and never stops the robot; a
		// journal failure still does.
		code, refused := execution.RejectionCode(err)
		command.Attempts++
		if refused || command.Attempts >= hubEditAttempts {
			command.Done, command.Rejected = true, true
			m.deps.Logger().Warn("hub edit dropped", zap.String("action", string(command.Pending.Action)), zap.String("reason", code), zap.Int("attempts", command.Attempts), zap.Int64("order_id", command.OrderID), zap.String("lot", string(command.Pending.Lot)), zap.Error(err))
			if saveErr := m.saveLocked(); saveErr != nil {
				return saveErr
			}
			return errSharedEntryRejected
		}
		if saveErr := m.saveLocked(); saveErr != nil {
			return saveErr
		}
		return fmt.Errorf("%w: %v", errHubEditUnconfirmed, err)
	}
	if err != nil {
		return err
	}
	command.Done = true
	return m.saveLocked()
}

// hubRetryBase is the first retry wait; it doubles up to 30s.
var hubRetryBase = time.Second

// hubRetryable reports a generic hub failure (unreachable hub or a failed
// owner operation, usually an unstable exchange network) that may succeed later.
func hubRetryable(err error) bool {
	return errors.Is(err, execution.ErrHubRequestFailed) || errors.Is(err, execution.ErrHubOperationFailed)
}

// retryHub runs op, retrying transient hub failures with capped backoff until it
// succeeds, fails permanently or the manager stops. Skipped when once is set.
func (m *HubOrderMgr) retryHub(what string, once bool, op func() error) error {
	delay := hubRetryBase
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil || once || !hubRetryable(err) || m.ctx.Err() != nil {
			return err
		}
		m.deps.Logger().Warn("hub operation failed, retrying", zap.String("op", what), zap.Int("attempt", attempt), zap.Duration("wait", delay), zap.Error(err))
		select {
		case <-m.ctx.Done():
			return err
		case <-time.After(delay):
		}
		delay = min(delay*2, 30*time.Second)
	}
}
func (m *HubOrderMgr) nextLocked(strategy execution.StrategyID) (string, uint64, uint64, error) {
	return m.nextSeqLocked(strategy, true)
}

// nextSeqLocked allocates the next command id and sequence. With resume it
// first retries unacknowledged frozen commands (a lost acknowledgement blocks
// newer commands); without it the caller only journals and sends nothing.
func (m *HubOrderMgr) nextSeqLocked(strategy execution.StrategyID, resume bool) (string, uint64, uint64, error) {
	w := m.journal.Writers[strategy]
	if w == nil || w.Sequence == ^uint64(0) {
		return "", 0, 0, errors.New("biz: Hub writer sequence unavailable")
	}
	if resume && !m.sendReady {
		// before the sender runs (start-up) the frozen commands are resent here; afterwards the sender owns them
		if err := m.resumeCommands(); err != nil {
			return "", 0, 0, err
		}
	}
	w.Sequence++
	m.journal.Serial++
	return fmt.Sprintf("ts/%s/%d", m.journal.Session, m.journal.Serial), w.Lease.Epoch, w.Sequence, nil
}
func (m *HubOrderMgr) strategy(name string) (string, SharedStrategyBinding, error) {
	if name == "" && len(m.config.Bridge.Strategies) == 1 {
		for n := range m.config.Bridge.Strategies {
			name = n
		}
	}
	b, ok := m.config.Bridge.Strategies[name]
	if !ok {
		return "", b, errors.New("biz: ambiguous Hub strategy")
	}
	return name, b, nil
}

// routeLocked decides, per instrument, whether this account may send an order: the instrument's market
// (Catalog.MarketOf) must have a broker and be traded by the account, and the account must not have refused the
// instrument when it registered its units. The refusal is typed and concerns this order only; the account and
// its other instruments keep trading.
func (m *HubOrderMgr) routeLocked(exs *orm.Instrument) error {
	if refusal := m.config.Refused[exs.Symbol]; refusal != nil {
		return refusal
	}
	if m.deps.Symbols == nil || m.deps.Markets.Len() == 0 {
		return nil
	}
	market := m.deps.Symbols.MarketOf(exs)
	if market == nil {
		// no market lists the instrument (a runtime with one market serves it as before)
		if m.deps.Markets.Len() == 1 {
			return nil
		}
		return errs.NewMsg(errs.CodeNotSupport, "instrument %s belongs to no market of this runtime: no trading venue", exs.Symbol)
	}
	if _, err := market.TradeExchange(); err != nil {
		return err
	}
	if account := m.config.Account.Account; !market.TradedBy(account) && !market.TradedBy(m.deps.DefaultAccount) {
		return errs.NewMsg(errs.CodeNotSupport, "instrument %s belongs to market %s (broker %s), which account %s does not trade", exs.Symbol, market.Label, market.TradeVenueID(), account)
	}
	return nil
}

func (m *HubOrderMgr) EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error) {
	return m.enter(exs, tf, req, nil)
}
func (m *HubOrderMgr) enter(exs *orm.Instrument, tf string, req *strat.EnterReq, source map[string]any) (*ormo.InOutOrder, *errs.Error) {
	if exs == nil || req == nil {
		return nil, sharedBridgeError(errors.New("biz: missing Hub entry"))
	}
	m.mu.Lock()
	m.started = true
	id, err := m.enterLocked(exs, tf, req, source)
	m.markRollDoneLocked(req, err)
	m.mu.Unlock()
	// Callbacks of entries dropped by this request (or by an older frozen command
	// resent on the way) run here, outside m.mu; requests they queue are flushed
	// by deliver, or by the enclosing ProcessOrders drain.
	m.deliverDrops()
	if errors.Is(err, errSharedEntryRejected) {
		return nil, nil
	}
	if refusal := hubRouteRefusal(err); refusal != nil {
		// a typed per-instrument refusal: reported as it is, nothing was sent and nothing is frozen
		m.deps.Logger().Warn("order refused: the instrument is not traded by this account", zap.String("account", m.config.Account.Account), zap.String("symbol", exs.Symbol), zap.Error(err))
		return nil, refusal
	}
	if err == nil {
		err = m.poll(false)
	}
	if err != nil {
		return nil, sharedBridgeError(err)
	}
	od := m.order(id)
	if od == nil {
		m.mu.Lock()
		for _, cmd := range m.journal.Commands {
			if cmd.OrderID == id && cmd.Pending != nil && cmd.Pending.Metadata != nil {
				k := hubLotKey(cmd.Pending.Strategy, cmd.Pending.Lot)
				lot := m.journal.Lots[k]
				if lot == nil {
					lot = &hubProjectedLot{Record: execution.TimeSeriesProjectionRecord{TimeSeriesLotKey: execution.TimeSeriesLotKey{Strategy: cmd.Pending.Strategy, Lot: cmd.Pending.Lot}, Metadata: *cmd.Pending.Metadata}, Provisional: true}
					m.journal.Lots[k] = lot
				}

				od, err = m.viewLocked(lot, true)
				if err == nil {
					orders, lock := m.deps.Orders.GetOpenODs(m.deps.DefaultAccount)
					lock.Lock()
					orders[id] = od
					lock.Unlock()
				}
				break
			}
		}
		m.mu.Unlock()
	}
	if err != nil {
		return nil, sharedBridgeError(err)
	}
	return od, nil
}
func (m *HubOrderMgr) enterLocked(exs *orm.Instrument, tf string, req *strat.EnterReq, source map[string]any) (int64, error) {
	if m.lastError != nil {
		return 0, m.lastError
	}
	name, b, err := m.strategy(req.StratName)
	if err != nil {
		return 0, err
	}
	// The order goes to the broker of the instrument's own market, and only when this account trades it.
	if err := m.routeLocked(exs); err != nil {
		return 0, err
	}
	instrument, ok := m.config.Bridge.Instruments[exs.Symbol]
	if !ok {
		if exs.Kind == orm.KindFuture && !exs.Combined && source[ormo.OdInfoSignalSymbol] != nil {
			return 0, errs.NewMsg(errs.CodeNotSupport, "contract %s of continuous instrument %v is not declared by this account: declare every contract of the product in the account's execution instruments", exs.Symbol, source[ormo.OdInfoSignalSymbol])
		}
		return 0, errors.New("biz: undeclared Hub symbol")
	}
	hash, err := sharedHash(struct {
		Symbol, TF string
		Request    strat.EnterReq
		Source     map[string]any
	}{exs.Symbol, tf, *req, source})
	if err != nil {
		return 0, err
	}
	key := string(b.ID) + "/entry/" + req.CommandID
	if req.CommandID != "" {
		if cmd := m.journal.Commands[key]; cmd != nil {
			if cmd.Imported {
				if len(cmd.OrderIDs) == 0 {
					return 0, errSharedEntryRejected
				}
				return cmd.OrderIDs[0], nil
			}
			if cmd.Hash != hash {
				return 0, errors.New("biz: Hub command ID reused")
			}
			if !cmd.Done {
				err = m.submitLocked(cmd)
			}
			if cmd.Rejected {
				return 0, errSharedEntryRejected
			}
			return cmd.OrderID, err
		}
	}
	copy := *req
	copy.StratName = name
	defaults := makeRuntimeOrderConfig(m.deps, m.deps.DefaultAccount)
	// Rejected in dry_run as in live: the owner trades one account leverage.
	gate := entryGate{runtimeCfg: defaults}
	if copy.Leverage != 0 && copy.Leverage != gate.accountLeverage() {
		return 0, errors.New("biz: Hub leverage changes are unsupported")
	}
	if copy.Leverage == 0 {
		copy.Leverage = gate.accountLeverage()
	}
	// A stop entry (trigger, no limit) keeps the empty type like LocalOrderMgr's
	// request: a default limit near the market would turn it into a stop-limit
	// whose limit can no longer fill after the trigger.
	defaultStyle := copy.OrderType == core.OrderTypeEmpty && defaults.orderType != "" && !(copy.Stop > 0 && copy.Limit == 0)
	if defaultStyle {
		copy.OrderType = slices.Index(core.OrderTypeEnums, defaults.orderType)
	}
	if copy.OrderType < core.OrderTypeEmpty || copy.OrderType > core.OrderTypeLimitMaker {
		return 0, errors.New("biz: unsupported Hub order type")
	}
	q, err := m.config.Client.VisibleQuote(m.ctx, m.config.Account, instrument.ID)
	if err != nil {
		return 0, err
	}
	if defaultStyle && core.IsLimitOrder(copy.OrderType) && copy.Limit == 0 {
		side := execution.Buy
		if copy.Short {
			side = execution.Sell
		}
		copy.Limit, err = m.config.Bridge.DefaultLimitPrice(m.ctx, instrument.ID, side, defaults.limitVolSecs)
		if err != nil {
			return 0, err
		}
	}
	if copy.Limit > 0 && copy.StopBars == 0 {
		copy.StopBars = defaults.stopEnterBars
	}
	roundEntryLimits(&copy, instrument.PriceTick)
	snapshot, err := m.config.Client.Snapshot(m.ctx, m.config.Account)
	if err != nil {
		return 0, err
	}
	definitions, err := m.config.Client.PendingOrders(m.ctx, m.config.Account)
	if err != nil {
		return 0, err
	}
	state := sharedTSCheckpoint{Orders: map[string]*sharedTSOrder{}, Admission: m.journal.Admission}
	names := map[execution.StrategyID]string{}
	for n, b := range m.config.Bridge.Strategies {
		names[b.ID] = n
	}
	for _, p := range definitions {
		n := names[p.Order.Strategy]
		if n != "" {
			state.Orders[hubLotKey(p.Order.Strategy, p.Order.Lot)] = &sharedTSOrder{PendingOrder: p.Order, StrategyName: n}
		}
	}
	if _, active, _ := timeSeriesLossStop(m.deps); active {
		status, err := m.config.Client.LossStopStatus(m.ctx, m.config.Account)
		if err != nil {
			return 0, err
		}
		if err = applyLossStopPause(m.deps, status); err != nil {
			return 0, err
		}
	}
	// the job that owns the order: the continuous instrument that signalled it, else the instrument itself
	policySymbol := exs.Symbol
	if sym, _ := source[ormo.OdInfoSignalSymbol].(string); sym != "" {
		policySymbol = sym
	}
	allowed, err := admitTimeSeriesEntryAdopting(m.deps, timeSeriesJobPolicies(m.jobs, policySymbol, tf), &state, snapshot, exs, tf, &copy)
	if err != nil {
		return 0, err
	}
	if !allowed {
		return 0, errSharedEntryRejected
	}
	// Ladder / OCO are orchestrated by the robot from the first rung and the
	// group id; a request that cannot be expressed is refused, never dropped.
	plan, err := newHubLotPlan(&copy, q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2)).InexactFloat64())
	if err != nil {
		rejected := hubRejectLadderPlan(m, name, exs.Symbol, req.Tag, err)
		if saveErr := m.queueRequestDropLocked(name, exs.Symbol, tf, int32(exs.ID), &copy, 0, hubDropLadder, "entry rejected: take-profit ladder / OCO group cannot be expressed on the Hub path: "+err.Error()); saveErr != nil {
			return 0, saveErr
		}
		return 0, rejected
	}
	nav := snapshot.SyntheticStrategyCash[b.ID]
	for _, lot := range snapshot.Lots {
		if lot.Strategy == b.ID && lot.SignedSteps != 0 {
			mark, err := m.config.Client.VisibleQuote(m.ctx, m.config.Account, lot.Instrument.ID)
			if err != nil {
				return 0, err
			}
			nav = nav.Add(lot.EquityValue(mark.Bid.Add(mark.Ask).Div(dnum.NewFromInt(2))))
		}
	}
	commandID, epoch, sequence, err := m.nextLocked(b.ID)
	if err != nil {
		return 0, err
	}
	if copy.CommandID == "" {
		copy.CommandID = commandID
		key = string(b.ID) + "/entry/" + commandID
	}
	// Positive random facade IDs avoid collisions between robots sharing an account.
	// 52 bits keep them exact in JSON consumers that read numbers as float64
	// (browsers): a larger ID is rounded there and no longer names the order.
	random, err := hubRandomID()
	if err != nil {
		return 0, err
	}
	var orderID int64
	for _, c := range []byte(random[:13]) {
		orderID = orderID*16 + int64(slices.Index([]byte("0123456789abcdef"), c))
	}
	orderID++
	lot := execution.VirtualLotID("ts/" + m.journal.Session + "/" + fmt.Sprint(m.journal.Serial))
	c := IntentBridgeContext{Account: m.config.Account, Strategy: b.ID, StrategyName: name, Lot: lot, Intent: execution.VirtualIntentID(commandID), Instrument: instrument.ID, QuantityStep: instrument.QuantityStep, ContractSize: instrument.ContractSize, ReferencePrice: q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2)), StrategyNAV: nav, StakeNAVFraction: b.StakeNAVFraction, MaxNotional: b.MaxNotional, NowMS: m.deps.Clock.TimeMS()}
	info := map[string]any{}
	for k, v := range req.Infos {
		info[k] = v
	}
	for k, v := range source {
		info[k] = v
	}
	command, err := BridgeTimeSeriesEntryCommand(c, exs, tf, orderID, &copy, m.config.Bridge.OrderPolicy, info)
	if err == nil && command.Create != nil {
		// The owner refuses an order below the venue minimum, and a refused
		// frozen command stops this robot. Size is a property of the request,
		// not of the account, so it is checked here before anything is frozen.
		steps := command.Create.QuantitySteps
		if steps < instrument.MinSteps || instrument.Notional(steps, c.ReferencePrice).LessThan(instrument.MinNotional) {
			err = errEntrySizeRejected
		}
	}
	if errors.Is(err, errEntrySizeRejected) {
		// Nothing was frozen or sent: give the unused command identity back.
		m.journal.Writers[b.ID].Sequence--
		m.journal.Serial--
		m.deps.Logger().Warn("entry rejected: size below the tradable minimum or above the strategy allowance",
			zap.String("strategy", name), zap.String("symbol", exs.Symbol), zap.String("tag", req.Tag),
			zap.String("reference_price", c.ReferencePrice.String()), zap.String("min_notional", instrument.MinNotional.String()), zap.Int64("min_steps", instrument.MinSteps))
		if saveErr := m.queueRequestDropLocked(name, exs.Symbol, tf, int32(exs.ID), &copy, orderID, hubDropSize, "entry rejected: size below the tradable minimum or above the strategy allowance"); saveErr != nil {
			return 0, saveErr
		}
		return 0, errSharedEntryRejected
	}
	if err != nil {
		return 0, err
	}
	command.StrategyEpoch, command.StrategySequence = epoch, sequence
	frozen := &hubFrozenCommand{Hash: hash, Pending: &command, OrderID: orderID}
	m.journal.Commands[key] = frozen
	if plan != nil {
		if m.journal.Plans == nil {
			m.journal.Plans = map[string]*hubLotPlan{}
		}
		m.journal.Plans[hubLotKey(b.ID, lot)] = plan
	}
	previousAdmission := m.journal.Admission
	m.journal.Admission = state.Admission
	if err = m.saveLocked(); err != nil {
		return 0, err
	}
	frozen.prevAdmission = &previousAdmission
	err = m.submitLocked(frozen)
	if errors.Is(err, errSharedEntryRejected) {
		// The owner refused the entry before committing anything: it must not
		// use up this bar's open-order capacity.
		m.journal.Admission = previousAdmission
		if saveErr := m.saveLocked(); saveErr != nil {
			return 0, saveErr
		}
	}
	return orderID, err
}
func sharedHash(v any) (string, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(body), nil
}
func (m *HubOrderMgr) order(id int64) *ormo.InOutOrder {
	ods, lock := m.deps.Orders.GetOpenODs(m.deps.DefaultAccount)
	lock.Lock()
	defer lock.Unlock()
	return ods[id]
}

func (m *HubOrderMgr) ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	return m.exit(pairs, "", req)
}
func (m *HubOrderMgr) exit(pairs, tf string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	if req == nil {
		return nil, sharedBridgeError(errors.New("biz: missing Hub exit"))
	}
	m.mu.Lock()
	m.started = true
	results, err := m.exitLocked(pairs, tf, req)
	m.mu.Unlock()
	if errors.Is(err, errSharedEntryRejected) {
		// The owner refused the reduction (below the venue minimum): the
		// position is unchanged and no order view is returned.
		return nil, nil
	}
	if err == nil {
		err = m.poll(false)
	}
	if err != nil {
		return nil, sharedBridgeError(err)
	}
	var ods []*ormo.InOutOrder
	for _, r := range results {
		if od := m.order(r.OrderID); od != nil {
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
func (m *HubOrderMgr) exitTargets(pairs string, req *strat.ExitReq) []*ormo.InOutOrder {
	symbols := map[string]bool{}
	for _, symbol := range strings.Split(pairs, ",") {
		if symbol = strings.TrimSpace(symbol); symbol != "" {
			symbols[symbol] = true
		}
	}
	open, lock := m.deps.Orders.GetOpenODs(m.deps.DefaultAccount)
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
	sortOrdersByID(out)
	return out
}
func (m *HubOrderMgr) exitLocked(pairs, tf string, req *strat.ExitReq) ([]execution.TimeSeriesExitResult, error) {
	return m.exitLockedMode(pairs, tf, req, true)
}

// exitLockedMode is exitLocked; with send=false the exit is only frozen into the
// journal (same key, hash, CommandID and sequence as the normal path) so a
// restart resends it. A duplicate with the same hash is not frozen twice.
func (m *HubOrderMgr) exitLockedMode(pairs, tf string, req *strat.ExitReq, send bool) ([]execution.TimeSeriesExitResult, error) {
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
	hash, err := sharedHash(struct {
		Pairs, TF string
		Request   strat.ExitReq
	}{pairs, tf, *req})
	if err != nil {
		return nil, err
	}
	key := string(b.ID) + "/exit/" + req.CommandID
	if req.CommandID != "" {
		if cmd := m.journal.Commands[key]; cmd != nil {
			if cmd.Imported {
				results := make([]execution.TimeSeriesExitResult, 0, len(cmd.OrderIDs))
				for _, id := range cmd.OrderIDs {
					results = append(results, execution.TimeSeriesExitResult{OrderID: id})
				}
				return results, nil
			}
			if cmd.Hash != hash {
				return nil, errors.New("biz: Hub exit ID reused")
			}
			if !cmd.Done && send {
				err = m.submitLocked(cmd)
			}
			if err == nil {
				err = deferred
			}
			return cmd.Results, err
		}
	}
	if send && !m.sendReady {
		if e := m.resumeCommands(); e != nil {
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
			if od := m.order(copy.OrderID); od != nil {
				orderSymbol = od.Symbol
			}
		}
		if tick, ok := exitTick(m.config.Bridge.Instruments, pairs, orderSymbol); ok {
			copy.Limit = roundToTick(copy.Limit, tick)
		}
	}
	command, err := BridgeTimeSeriesExitCommand(b.ID, name, pairs, tf, &copy)
	if err != nil {
		return nil, err
	}
	command.StrategyEpoch, command.StrategySequence = epoch, seq
	frozen := &hubFrozenCommand{Hash: hash, Exit: &command}
	m.journal.Commands[key] = frozen
	if err = m.saveLocked(); err == nil && send {
		err = m.submitLocked(frozen)
	}
	if err == nil {
		err = deferred
	}
	return frozen.Results, err
}
func (m *HubOrderMgr) ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	if od == nil || req == nil {
		return nil, sharedBridgeError(errors.New("biz: missing Hub exit order"))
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
func (m *HubOrderMgr) ExitAndFill(ods []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
	rollExit := req != nil && (req.Tag == core.ExitTagRoll || req.Tag == core.ExitTagExpiryGuard)
	if req != nil && req.Tag == core.ExitTagRoll {
		// the entry leg that follows is recorded before the old leg is sent
		if err := m.noteRollExits(ods); err != nil {
			return sharedBridgeError(err)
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
func (m *HubOrderMgr) RelayOrders(ods []*ormo.InOutOrder) *errs.Error {
	if len(ods) > 0 {
		return sharedBridgeError(errors.New("biz: Hub relay requires explicit execution takeover policy"))
	}
	return nil
}
func (m *HubOrderMgr) UpdateByDataSeries(_ []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	if err := m.observeLedgerBar(evt); err != nil {
		return sharedBridgeError(err)
	}
	m.mu.Lock()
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
	m.mu.Unlock()
	if m.config.LocalAccount && evt != nil && evt.Closed && !evt.IsWarmUp {
		// No Hub host observes this robot's feeds: persist the closed bar so
		// StopBars expiry advances, as SharedOrderMgr does for its account.
		if observer, ok := m.config.Client.(interface {
			ObservePendingFeed(context.Context, execution.AccountKey, execution.PendingFeedObservation) (bool, error)
		}); ok {
			if _, err := observer.ObservePendingFeed(m.ctx, m.config.Account, execution.PendingFeedObservation{
				Feed: execution.PendingFeedID(sharedFeedKey(evt.Sid, evt.TimeFrame)), EndMS: evt.EndMS, Closed: true,
			}); err != nil {
				return sharedBridgeError(err)
			}
		}
	}
	if err := m.poll(false); err != nil {
		return sharedBridgeError(err)
	}
	return nil
}
func (m *HubOrderMgr) OnEnvEnd(row *orm.DataSeries) *errs.Error {
	if row == nil || row.IsWarmUp {
		return nil
	}
	exs := orm.ResolveSeriesExSymbolWithSymbolState(m.deps.Symbols, row)
	if exs == nil || exs.Symbol == "" {
		return sharedBridgeError(errors.New("biz: Hub environment end requires resolved symbol"))
	}
	for name := range m.config.Bridge.Strategies {
		if _, err := m.exit(exs.Symbol, "", &strat.ExitReq{StratName: name, Tag: core.ExitTagEnvEnd, Dirt: core.OdDirtBoth}); err != nil {
			return err
		}
	}
	return nil
}

func (m *HubOrderMgr) BindJobs(jobs []*strat.StratJob) error {
	if err := m.CheckContinuous(jobs); err != nil {
		return err
	}
	pending := map[sharedJobIdentity]*strat.StratJob{}
	for _, j := range jobs {
		if j == nil || j.Strat == nil || j.Ins == nil || j.TimeFrame == "" {
			return errors.New("biz: incomplete Hub job")
		}
		if _, ok := m.config.Bridge.Strategies[j.Strat.Name]; !ok {
			return errors.New("biz: unknown Hub job strategy")
		}
		key := sharedJobIdentity{j.Strat.Name, j.Ins.Symbol, j.TimeFrame}
		if pending[key] != nil {
			return errors.New("biz: duplicate Hub job")
		}
		pending[key] = j
	}
	m.mu.Lock()
	for key, j := range pending {
		m.jobs[key] = j
	}
	m.started = true
	m.publishJobsLocked()
	m.mu.Unlock()
	return m.poll(false)
}

func (m *HubOrderMgr) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if job == nil || !job.Eng().BeginOrderProcessing() {
		return nil, nil, nil
	}
	finished := false
	defer func() {
		if !finished {
			job.Eng().EndOrderProcessing()
		}
	}()
	if job.Strat != nil && job.Ins != nil {
		m.mu.Lock()
		m.jobs[sharedJobIdentity{job.Strat.Name, job.Ins.Symbol, job.TimeFrame}] = job
		m.started = true
		m.mu.Unlock()
		if err := m.poll(false); err != nil {
			m.salvageQueued(job, nil, nil)
			return nil, nil, sharedBridgeError(err)
		}
	}
	var entries, exits []*ormo.InOutOrder
	// Orders live on actual contracts: a job on a continuous instrument trades the contract in effect, signals
	// for it and exits on every contract it holds (hub_roll.go).
	exs, source, pairs := hubJobTarget(job)
	for {
		ent, ext := job.Eng().DrainOrderRequests()
		if len(ent) == 0 && len(ext) == 0 {
			if job.Eng().FinishOrderProcessing() {
				finished = true
				break
			}
			continue
		}
		if exs == nil {
			// a continuous instrument without a contract in effect cannot trade; the requests are dropped
			return entries, exits, errs.NewMsg(core.ErrInvalidSymbol, "continuous instrument %s has no contract in effect", job.Ins.Symbol)
		}
		for i, r := range ent {
			copy := *r
			if copy.StratName == "" && job.Strat != nil {
				copy.StratName = job.Strat.Name
			}
			od, err := m.enter(exs, job.TimeFrame, &copy, source)
			if err != nil {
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
			if err != nil {
				m.salvageQueued(job, nil, ext[i+1:])
				return entries, exits, err
			}
			exits = append(exits, ods...)
		}
	}
	return entries, exits, nil
}

// salvageQueued runs when ProcessOrders fails. The request that failed is
// already journaled (or never was and is the caller's error); every other
// request the strategy queued (the unprocessed rest of the drained batch plus
// anything still queued) was already acknowledged to the strategy, so exits are
// frozen into the journal without sending and a restart resends them. Entries
// are dropped with a warning: a fresh entry after a failure would be stale.
func (m *HubOrderMgr) salvageQueued(job *strat.StratJob, ent []*strat.EnterReq, ext []*strat.ExitReq) {
	qe, qx := job.Eng().DrainOrderRequests()
	ent, ext = append(ent, qe...), append(ext, qx...)
	for _, r := range ent {
		if r == nil {
			continue
		}
		m.deps.Logger().Warn("hub dropped a queued entry after an order processing failure",
			zap.String("strategy", r.StratName), zap.String("tag", r.Tag), zap.String("command_id", r.CommandID))
	}
	if len(ext) == 0 || job.Ins == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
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
			m.deps.Logger().Error("hub could not journal a queued exit after an order processing failure",
				zap.String("strategy", copy.StratName), zap.String("tag", copy.Tag), zap.String("command_id", copy.CommandID), zap.Error(err))
			continue
		}
		m.deps.Logger().Warn("hub froze a queued exit without sending after an order processing failure; it is resent on restart",
			zap.String("strategy", copy.StratName), zap.String("tag", copy.Tag), zap.String("command_id", copy.CommandID))
	}
}

// hubPortNil reports a nil port, including a typed-nil pointer stored in the
// interface (a nil *HubClient or *LocalHubPort would otherwise pass == nil).
func hubPortNil(p execution.HubPort) bool {
	switch v := p.(type) {
	case nil:
		return true
	case *execution.HubClient:
		return v == nil
	case *execution.LocalHubPort:
		return v == nil
	}
	return false
}

// hubRouteRefusal returns the typed refusal of an order whose instrument this account does not trade: a market
// without a broker or of another broker (errs.CodeNotSupport) or an instrument the ledger does not support
// (*execution.UnsupportedError, reported as errs.CodeNotSupport with the cause attached). nil for anything else.
func hubRouteRefusal(err error) *errs.Error {
	if err == nil {
		return nil
	}
	var typed *errs.Error
	if errors.As(err, &typed) && typed.Code == errs.CodeNotSupport {
		return typed
	}
	if errors.Is(err, execution.ErrUnsupported) {
		return errs.New(errs.CodeNotSupport, err)
	}
	return nil
}
