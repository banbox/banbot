package orders

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/strat"
)

const (
	// hubAccountReaderTTL bounds how often one runtime asks the Hub for its
	// account: strategy callbacks and per-bar equity observation share a read.
	hubAccountReaderTTL = time.Second
	// hubAccountReaderTimeout bounds one refresh (Snapshot plus quotes).
	hubAccountReaderTimeout = 3 * time.Second
)

// HubAccountReader is a READ-ONLY view of a Hub account for a runtime that has
// no time-series order manager (a factor-only Hub robot). It never sends
// commands, claims writers or keeps a journal. Metrics reads use a short TTL.
type HubAccountReader struct {
	client  execution.HubPort
	account execution.AccountKey
	bridge  *biz.SharedOrderBridgeConfig // only Risk is used (margin rate, marks)

	mu     sync.Mutex
	at     time.Time
	cached strat.AccountMetrics
	calls  int64 // Hub RPC rounds performed (Snapshot rounds), for tests
	// stamp, when set, reports a value that changes whenever this robot's own
	// orders or the polled ledger cursor move; ok=false means "busy, do not
	// trust the cache". A changed stamp expires the cache before the TTL.
	stamp   func() (v [2]int64, ok bool)
	stampAt [2]int64
	nowFunc func() time.Time
}

// BindHubAccountReader registers a read-only Hub account binding for a runtime
// (keyed by its trading state, the same owner used for strategy account
// metrics). The returned release function removes it. It changes nothing about
// how orders flow.
func BindHubAccountReader(deps *biz.RuntimeDeps, client execution.HubPort, account execution.AccountKey, risk execution.PortfolioRisk) (func(), error) {
	release, _, err := bindHubAccountReader(deps, client, account, risk)
	return release, err
}

// BoundHubAccountReader returns the runtime's cached Hub account reader: the
// read-only binding of a factor-only robot, or the lazily built reader of a
// time-series Hub robot. Nil when the runtime has neither.
func BoundHubAccountReader(deps *biz.RuntimeDeps) *HubAccountReader {
	if r := LookupHubAccountReader(deps); r != nil {
		return r
	}
	return HubTSAccountReader(deps)
}

func bindHubAccountReader(deps *biz.RuntimeDeps, client execution.HubPort, account execution.AccountKey, risk execution.PortfolioRisk) (func(), *HubAccountReader, error) {
	if deps.Trading == nil || biz.HubPortNil(client) {
		return nil, nil, errors.New("biz: hub account reader requires a trading state and Hub client")
	}
	if err := account.Validate(); err != nil {
		return nil, nil, err
	}
	if deps.ExecKind() != biz.ExecLocal {
		return nil, nil, errors.New("biz: runtime already has an execution account binding")
	}
	reader := &HubAccountReader{client: client, account: account, bridge: &biz.SharedOrderBridgeConfig{Risk: risk}, nowFunc: time.Now}
	if !biz.SlotOf[HubAccountReader](deps.Trading).CompareAndSwap(nil, reader) {
		return nil, nil, errors.New("biz: hub account reader already bound")
	}
	deps.Trading.Ver.Add(1) // the account-run snapshot reads equity from the reader from now on
	return func() {
		if biz.SlotOf[HubAccountReader](deps.Trading).CompareAndSwap(reader, nil) {
			deps.Trading.Ver.Add(1)
		}
	}, reader, nil
}

func LookupHubAccountReader(deps *biz.RuntimeDeps) *HubAccountReader {
	if deps.Trading == nil {
		return nil
	}
	return biz.SlotOf[HubAccountReader](deps.Trading).Load()
}

// RPCRounds reports how many Hub refreshes (Snapshot rounds) were performed.
func (r *HubAccountReader) RPCRounds() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// Currency returns the settlement currency of the bound account.
func (r *HubAccountReader) Currency() string { return r.account.SettlementDomain }

// HubDashboardReader exposes ledger and mark reads. Newer ports can also
// implement the optional DashboardStatus, DashboardTargets and recovery reads.
type HubDashboardReader interface {
	Snapshot(context.Context, execution.AccountKey) (execution.AccountSnapshot, error)
	VisibleQuote(context.Context, execution.AccountKey, string) (execution.VisibleQuote, error)
}

// DashboardAccount returns the account and its read-only dashboard transport.
func (r *HubAccountReader) DashboardAccount() (execution.AccountKey, HubDashboardReader) {
	return r.account, r.client
}

func (r *HubAccountReader) Read(deps *biz.RuntimeDeps) strat.AccountMetrics {
	r.mu.Lock()
	defer r.mu.Unlock()
	var cur [2]int64
	trusted := true
	if r.stamp != nil {
		cur, trusted = r.stamp()
	}
	if trusted && !r.at.IsZero() && r.nowFunc().Sub(r.at) < hubAccountReaderTTL && (r.stamp == nil || cur == r.stampAt) {
		return r.cached
	}
	r.cached = r.fetch(deps)
	r.at, r.stampAt = r.nowFunc(), cur
	if !trusted {
		r.at = time.Time{} // never serve a read taken while a command was in flight
	}
	return r.cached
}

func (r *HubAccountReader) fetch(deps *biz.RuntimeDeps) strat.AccountMetrics {
	r.calls++
	parent := context.Background()
	if deps.Core != nil && deps.Core.Context() != nil {
		parent = deps.Core.Context()
	}
	ctx, cancel := context.WithTimeout(parent, hubAccountReaderTimeout)
	defer cancel()
	snapshot, err := r.client.Snapshot(ctx, r.account)
	if err != nil {
		return strat.AccountMetrics{}
	}
	marks := make(map[string]dnum.Dec)
	for _, pos := range snapshot.ActualPositions {
		if pos.SignedSteps == 0 {
			continue
		}
		if _, exists := marks[pos.Instrument.ID]; exists {
			continue
		}
		if q, qErr := r.client.VisibleQuote(ctx, r.account, pos.Instrument.ID); qErr == nil &&
			q.Bid.IsPositive() && q.Ask.GreaterThanOrEqual(q.Bid) {
			marks[pos.Instrument.ID] = q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
		}
	}
	return snapshotToAccountMetrics(deps, snapshot, marks, r.bridge)
}

// TradingState.hubTS caches one reader per time-series Hub runtime. The reader
// is rebuilt if the runtime's bridge config pointer changes.
type HubTSReaderEntry struct {
	cfg    *biz.HubOrderBridgeConfig
	reader *HubAccountReader
}

// hubTSAccountReader returns the cached, timeout-bounded reader of a
// time-series Hub robot. Strategy equity reads and the per-bar equity
// observation share one Snapshot round per hubAccountReaderTTL; one round is
// bounded by hubAccountReaderTimeout. Sub-second callbacks (OnTick) may thus see
// account metrics up to 1s old, bars of 1m or longer are unaffected.
func HubTSAccountReader(deps *biz.RuntimeDeps) *HubAccountReader {
	cfg := deps.HubOrderBridge
	if cfg == nil || biz.HubPortNil(cfg.Client) {
		return nil
	}
	build := func() *HubAccountReader {
		return &HubAccountReader{client: cfg.Client, account: cfg.Account, bridge: &cfg.Bridge, nowFunc: time.Now,
			stamp: func() ([2]int64, bool) { return hubOrderStamp(deps.Trading) }}
	}
	if deps.Trading == nil {
		return build() // no stable owner to key on: single uncached fetch
	}
	if e := biz.SlotOf[HubTSReaderEntry](deps.Trading).Load(); e != nil && e.cfg == cfg {
		return e.reader
	}
	e := &HubTSReaderEntry{cfg: cfg, reader: build()}
	for {
		cur := biz.SlotOf[HubTSReaderEntry](deps.Trading).Load()
		if cur != nil && cur.cfg == cfg {
			return cur.reader
		}
		if biz.SlotOf[HubTSReaderEntry](deps.Trading).CompareAndSwap(cur, e) {
			return e.reader
		}
	}
}

// hubOrderStamp sums the command serial and ledger cursor of the runtime's Hub
// order managers, so the account cache expires as soon as this robot sends a
// command or applies a polled change (a fill by another writer). While a
// manager is busy with a command it reports ok=false.
func hubOrderStamp(state *biz.TradingState) (v [2]int64, ok bool) {
	for _, mgr := range biz.GetAllOdMgr(state) {
		m, isHub := mgr.(accountpkg.OrderStamper)
		if !isHub {
			continue
		}
		stamp, idle := m.OrderStamp()
		if !idle {
			return v, false
		}
		v[0] += stamp[0]
		v[1] += stamp[1]
	}
	return v, true
}

// orderStamp is the manager's command serial and ledger cursor; ok=false while a command is in flight.
func (m *HubOrderMgr) OrderStamp() (v [2]int64, ok bool) {
	if !m.Mu.TryLock() {
		return v, false
	}
	defer m.Mu.Unlock()
	return [2]int64{m.Journal.Serial, m.Journal.Cursor}, true
}
