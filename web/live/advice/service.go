// Package advice serves what the AI advice of a run decided: its status, the recorded decisions, their scoring
// against closed orders and an export, all reads of the caller's own account, and the one write, which pushes a
// market posture into a dry_run run. Text a model wrote (reason, answer) is untrusted and returned as plain text.
package advice

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/biz/aientry"
	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
)

// Service is what the handlers need of the advice of a running account. Implementations are safe for concurrent
// use and answer Status from memory or from reads of the store.
type Service interface {
	Status() Status
	// Identity marks the decisions of this bot and account in the store.
	Identity() string
	// Store holds the decisions of every bot and account that uses the same data directory; only List, Outcomes and
	// Export are used here, always with the identity of the run and the account of the caller. It is nil when the
	// service could not start.
	Store() llm.Store
	// PushPosture validates and records a posture computed outside and applies it. Any error refuses the
	// posture, also one that comes with a stored record (status invalid).
	PushPosture(p llm.PushedPosture) (llm.Pushed, error)
}

// Status is the current state of the advice of one account. Texts may come from a model or a provider and are
// untrusted.
type Status struct {
	Mode     string // shadow or paper
	Source   string // builtin or push
	Account  string // the account the service decides for
	Postures []Posture

	EveryMS, TTLMS int64       // posture.every and posture.ttl of the run
	Entries        EntryCounts // answers of the gate since the start of the run

	Failed string // why the service of mode shadow could not start, "" when it runs

	Usage       llm.Usage // of the bot and account in the current UTC day
	SharedUsage llm.Usage // of everyone who uses the store
	UsageKnown  bool
	Limits      llm.Budget // shared by all bots and accounts of the store
	ClockLeadMS int64      // how far stored decisions of the run are ahead of the clock

	Breaker        string // why the model is not asked at the moment, "" when it is
	BreakerUntilMS int64
	SkippedTicks   int64
	Failures       int
	LastError      string // of the last failed question: "<code>: <text>"

	Review  *Review         // of single orders, nil when it is off
	Propose *aientry.Status // entries strategies ask for, nil when they are off
}

// Review is the state of the reviews of single orders since the start of the run.
type Review struct {
	Apply                       string           // "" = only recorded, paper = answers change orders, shadow = worked out only
	Applied, Dropped            map[string]int64 // actions taken (or worked out), and answers that did nothing by reason
	Unavailable                 string           // why the reviewer could not be built
	SkippedByKind               map[string]map[string]int64
	Entries, Positions          bool
	Usage, SharedUsage          llm.Usage // review budget of the current UTC day
	UsageKnown                  bool
	Limits                      llm.Budget
	Breaker                     string
	BreakerUntilMS              int64
	Eligible, Asked, OK, Failed int64
	Skipped                     map[string]int64
	LastError                   string
}

// EntryCounts counts what the gate answered to new entries; in mode shadow, what it would have answered.
type EntryCounts struct {
	Passed, Scaled, Blocked int64
	ByReason                map[string]int64 // refused ones by code
}

// Posture is the posture of one policy and instrument as the gate sees it now, or would see it in shadow mode.
type Posture struct {
	Policy, Instrument    string
	State                 string // none, active, expired or not_yet_visible
	Applied               bool   // entries are decided by it; false in shadow mode
	RecordID              string // the fields from here on are set in state active
	AllowLong, AllowShort bool
	Ratio, Confidence     float64
	Reason, Model         string
	VisibleMS, ExpiresMS  int64
	Bars, BarsWanted      int // closed bars the last question showed, 0 when nothing was asked or counted
}

// API serves the advice of one account runtime.
type API struct {
	core *common.Core
	svc  atomic.Pointer[Service]
	// now is the clock of the rate limit.
	now    func() time.Time
	mu     sync.Mutex
	pushed map[string]pushSlot // by account
	export sync.Mutex
}

// New returns the handlers of a runtime; they report that advice is not enabled until Bind gives them a service.
func New(core *common.Core) *API {
	return &API{core: core, now: time.Now, pushed: map[string]pushSlot{}}
}

// Bind gives the handlers the advice service of the runtime; nil unbinds it.
func (a *API) Bind(s Service) {
	if s == nil {
		a.svc.Store(nil)
		return
	}
	a.svc.Store(&s)
}

func (a *API) service() Service {
	if s := a.svc.Load(); s != nil {
		return *s
	}
	return nil
}

func (a *API) shareAccountData() bool {
	cfg := a.core.ConfigView()
	return cfg != nil && cfg.AIAdvice != nil && cfg.AIAdvice.ShareAccountData
}

func unavailable(reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "advice", Reason: reason}
}

// storeOf is the store of a service that runs.
func storeOf(svc Service) (llm.Store, error) {
	if store := svc.Store(); store != nil {
		return store, nil
	}
	return nil, unavailable("the advice of this robot could not start, get_advice_status tells why")
}

func notEnabled() *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "advice", Reason: "ai_advice is not enabled on this robot"}
}
