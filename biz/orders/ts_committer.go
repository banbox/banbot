package orders

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/banbox/banbot/biz"
)

// tsCommitter is the commit/transport semantics of a TSOrderMgr. Everything else of the manager (order
// lifecycle, projection, take-profit ladder, OCO, state machine) is the same for every account form; only these
// four decisions differ:
//
//   - where a decision becomes durable before it is sent (persist-before-send): a fsynced journal file, or nowhere;
//   - how a frozen command reaches the owner: handed to the sender goroutine, or sent inline by the caller
//     (BridgeConfig.SyncSend, always set for a replay);
//   - which clock stamps retry waits, follow-up back-offs and the unknown-outcome deadline;
//   - whether the manager runs background goroutines (sender, poller) and archives closed orders.
//
// journalCommitter serves live and dry-run robots. replayCommitter serves backtest and mixed replay, which run
// on one thread under the simulated clock and must not pay for a journal write per command.
type tsCommitter interface {
	// read returns the persisted journal body; found is false on a first start.
	read() (body []byte, found bool, err error)
	// save makes the journal durable and returns the bytes it wrote (nil when nothing is persisted). It is the
	// persist point of persist-before-send.
	save(j *HubOrderJournal) ([]byte, error)
	// background reports that the sender and poller goroutines run; otherwise every public call sends and polls
	// inline and no goroutine runs.
	background() bool
	// now is the manager's clock for waits and deadlines.
	now() time.Time
	// archives reports that closed orders are offered to the order-history archive.
	archives() bool
	// sessionID names one run of the journal inside lot identities. A live journal draws a random one; a replay
	// must give the same identities in every run (epoch is the writer epoch the account held when the robot started).
	sessionID(epoch uint64) (string, error)
	// facadeOrderID is the order ID a strategy sees; serial is the journal's command serial. Live IDs are random
	// (robots sharing an account must not collide); a replay numbers its orders by serial.
	facadeOrderID(serial int64) (int64, error)
	// capabilities are the mode-dependent rules of the manager that are not about durability.
	capabilities() tsCapabilities
	// release frees what the committer holds (the journal lock).
	release()
}

// tsCapabilities names every behaviour a TSOrderMgr takes from its mode instead of branching on the mode. The
// zero value is the live Hub rule set; a committer opts into another rule by setting a field.
type tsCapabilities struct {
	// LeverageChange lets an entry request a leverage other than the account's; the Hub owner refuses it.
	LeverageChange bool
	// Relay lets RelayOrders re-enter an order's remainder as a fresh entry. A live owner refuses it without an
	// explicit takeover policy.
	Relay bool
	// SettledLotsFrozen stops rebuilding the view of a lot that is flat, terminal and archived on every page: its
	// view was published when it settled, and an event that touches it again reopens it. The live rule rebuilds
	// every lot on every page.
	SettledLotsFrozen bool
	// KeepSettledLots keeps every settled lot in the journal for good. The live rule drops a lot that has been
	// settled for settledLotRetention (retireSettledLotsLocked): its history lives in the order archive, and the
	// journal is rewritten whole on every real save.
	KeepSettledLots bool
	// FailFast returns a transient hub failure to the caller instead of retrying it with wall-clock back-off. A
	// replay is single-threaded on the simulated clock: waiting would block it, so the caller decides.
	FailFast bool
	// AckedOrderChangesOnly restricts OdChgOrderChanged callbacks to the venue's acknowledged, partial, canceled and
	// rejected states, like the backtest order. false reports every OrderState event of the lot (the live rule).
	AckedOrderChangesOnly bool
	// PageAdvance acknowledges a projection page to the owner once, after the page, instead of after every event:
	// a replay never restarts, so the per-event cursor only costs store writes.
	PageAdvance bool
}

// journalCommitter is the live committer: an exclusive single-process journal file, written atomically and
// fsynced, with the sender and poller goroutines.
type journalCommitter struct {
	path string
	lock *os.File
}

func newJournalCommitter(cfg *biz.HubOrderBridgeConfig) (*journalCommitter, error) {
	if err := os.MkdirAll(filepath.Dir(cfg.StatePath), 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(cfg.StatePath+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = lockHubJournal(lock); err != nil {
		lock.Close()
		return nil, fmt.Errorf("biz: Hub robot journal already in use: %w", err)
	}
	return &journalCommitter{path: cfg.StatePath, lock: lock}, nil
}

func (c *journalCommitter) read() ([]byte, bool, error) {
	body, err := os.ReadFile(c.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	return body, err == nil, err
}

func (c *journalCommitter) save(j *HubOrderJournal) ([]byte, error) {
	body, err := json.Marshal(j)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(c.path)
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, ".hub-robot-*")
	if err != nil {
		return nil, err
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
		err = os.Rename(name, c.path)
	}
	if err == nil {
		var d *os.File
		d, err = os.Open(filepath.Dir(name))
		if err == nil {
			err = d.Sync()
			d.Close()
		}
	}
	if err != nil {
		return nil, err
	}
	return body, nil
}

func (c *journalCommitter) background() bool                 { return true }
func (c *journalCommitter) capabilities() tsCapabilities     { return tsCapabilities{} }
func (c *journalCommitter) now() time.Time                   { return time.Now() }
func (c *journalCommitter) archives() bool                   { return true }
func (c *journalCommitter) sessionID(uint64) (string, error) { return hubRandomID() }

func (c *journalCommitter) facadeOrderID(int64) (int64, error) { return hubFacadeOrderID() }

func (c *journalCommitter) release() {
	if c.lock != nil {
		unlockHubJournal(c.lock)
		c.lock.Close()
		c.lock = nil
	}
}

// replayCommitter is the backtest/mixed-replay committer: the journal lives only in memory (a replay never
// restarts, so there is nothing to recover and no write to pay for per command), commands are sent inline, and
// the clock is the simulated one, so a replay is deterministic and runs no goroutine.
type replayCommitter struct{ clock func() int64 }

func (c replayCommitter) read() ([]byte, bool, error)           { return nil, false, nil }
func (c replayCommitter) save(*HubOrderJournal) ([]byte, error) { return nil, nil }
func (c replayCommitter) background() bool                      { return false }
func (c replayCommitter) now() time.Time                        { return time.UnixMilli(c.clock()) }
func (c replayCommitter) archives() bool                        { return false }

func (c replayCommitter) capabilities() tsCapabilities {
	// the replay reports an order change when the venue acknowledges, fills partly, cancels or rejects it
	return tsCapabilities{Relay: true, LeverageChange: true, FailFast: true, SettledLotsFrozen: true, KeepSettledLots: true, AckedOrderChangesOnly: true, PageAdvance: true}
}

func (c replayCommitter) release() {}

// a replay names its session by the owner's writer epoch, which every new robot on the account advances: the
// identity is the same in every run and differs between robots (and restarts) of one account
func (c replayCommitter) sessionID(epoch uint64) (string, error) {
	return "r" + strconv.FormatUint(epoch, 10), nil
}

func (c replayCommitter) facadeOrderID(serial int64) (int64, error) { return serial, nil }

// committer is the manager's committer. A manager assembled without NewTSOrderMgr (test fixtures) commits like a
// live one, to the journal file named by its bridge config.
func (m *TSOrderMgr) committer() tsCommitter {
	if m.commit == nil {
		return &journalCommitter{path: m.Config.StatePath}
	}
	return m.commit
}
