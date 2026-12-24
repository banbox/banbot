// Package advice serves what the AI advice of a run decided: its status, the recorded decisions, their scoring
// against closed orders and an export, all reads of the caller's own account, and the one write, which pushes a
// market posture into a dry_run run. Text a model wrote (reason, answer) is untrusted and returned as plain text.
package advice

import (
	"sync"
	"sync/atomic"
	"time"

	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
)

// Service is what the handlers need of the advice of a running account. Implementations are safe for concurrent
// use and answer Status from memory or from reads of the store.
type Service interface {
	Status() Status
	// Store holds the decisions of every account that uses the same data directory; only List and Export are
	// used here, always with the account of the caller.
	Store() llm.Store
	// PushPosture validates and records a posture computed outside and applies it. Any error refuses the
	// posture, also one that comes with a stored record (status invalid).
	PushPosture(p llm.PushedPosture) (llm.Record, error)
}

// Status is the current state of the advice of one account. Texts may come from a model or a provider and are
// untrusted.
type Status struct {
	Mode     string // shadow or paper
	Source   string // builtin or push
	Account  string // the account the service decides for
	Postures []Posture

	Usage      llm.Usage // of the account in the current UTC day
	UsageKnown bool
	Limits     llm.Budget // shared by all accounts of the store

	Breaker        string // why the model is not asked at the moment, "" when it is
	BreakerUntilMS int64
	SkippedTicks   int64
	Failures       int
	LastError      string // code of the last failed question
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
}

// API serves the advice of one account runtime.
type API struct {
	core *common.Core
	svc  atomic.Pointer[Service]
	// now is the clock of the rate limit.
	now    func() time.Time
	mu     sync.Mutex
	pushed map[string]time.Time // last accepted push attempt per account
	export sync.Mutex
}

// New returns the handlers of a runtime; they report that advice is not enabled until Bind gives them a service.
func New(core *common.Core) *API {
	return &API{core: core, now: time.Now, pushed: map[string]time.Time{}}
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

func notEnabled() *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "advice", Reason: "ai_advice is not enabled on this robot"}
}
