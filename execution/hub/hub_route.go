package hub

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// A Hub command is declared once as a hubRoute: its wire name, its own request and response types, the Hub
// handler and the options of its error mapping. The Unix-socket server dispatches by name, HubClient calls the
// same value through callHub, and LocalHubPort runs the handler directly on deep copies (hub_clone.go). The
// failure mapping lives in hubRoute.execute (server side, the only place that sees raw errors) and in
// hubFault.err (client side, the only place that rebuilds typed errors).

// hubRoute is one Hub command.
type hubRoute[Req, Resp any] struct {
	name  string
	serve func(ctx context.Context, h *Hub, req Req) (Resp, error)
	// entryRejections reports whether the request is a new entry, the only command kind whose plan rejection
	// codes may be reported (a failed exit, edit or protection change can come from another lot in the plan).
	EntryRejections func(Req) bool `json:"-"`
	// unsupported is what a client reports for a Hub that does not know the route at all (older than the
	// command); nil leaves the generic operation failure.
	unsupported error
	cloneReq    func(Req) Req
	cloneResp   func(Resp) Resp
}

func NewHubRoute[Req, Resp any](name string, serve func(context.Context, *Hub, Req) (Resp, error)) hubRoute[Req, Resp] {
	return hubRoute[Req, Resp]{name: name, serve: serve, cloneReq: HubCloner[Req](), cloneResp: HubCloner[Resp]()}
}

// withEntryRejections lets plan rejection codes through for the requests that match.
func (r hubRoute[Req, Resp]) WithEntryRejections(entry func(Req) bool) hubRoute[Req, Resp] {
	r.EntryRejections = entry
	return r
}

// withUnsupported types the reply of a Hub that does not serve the route.
func (r hubRoute[Req, Resp]) withUnsupported(err error) hubRoute[Req, Resp] {
	r.unsupported = err
	return r
}

// hubNone is the request or response of a command without payload.
type HubNone struct{}

// hubReply is the wire reply of every command: the result, plus a fault when the command was refused or
// completed with a flagged outcome. A failure without a fault has no reply at all (generic failure).
type HubReply[Resp any] struct {
	Result Resp
	Fault  *HubFault `json:",omitempty"`
	// failureCode is the class of a failure without a fault; it travels in the HubFailureHeader of the reply.
	failureCode int
}

// HubFailureHeader carries the class of a generic failure (account.HubFailureCode): a number, never text.
const HubFailureHeader = "Ban-Hub-Failure-Code"

// hubFault carries only fixed codes and flags, never error text (factory and SDK errors may embed credentials).
type HubFault struct {
	// Rejected is a fixed code: the command was refused before any commit and must not be retried unchanged.
	Rejected string `json:",omitempty"`
	// CancellationRecovery: the policy entries cancellation was interrupted and needs controlled recovery.
	CancellationRecovery bool `json:",omitempty"`
	// EvidenceChanged: the policy evidence moved while the command was prepared.
	EvidenceChanged bool `json:",omitempty"`
	// SendFailed: the command committed but its send failed; the account needs recovery.
	SendFailed bool `json:",omitempty"`
	// LeaseBound: the lease binding belongs to another run (account.ErrLeaseBound).
	LeaseBound bool `json:",omitempty"`
	// SettleHub/SettleClient accompany a settle_protocol rejection.
	SettleHub    int `json:",omitempty"`
	SettleClient int `json:",omitempty"`
}

const (
	HubRejectedVenueMinimum = "venue_minimum"
	hubRejectedStaleWriter  = "stale_strategy_writer"
	hubRejectedSettleProto  = "settle_protocol"
)

// errHubSendFailed is the client-side form of hubFault.SendFailed; the command methods that can commit before
// they send translate it (a policy receipt carries it as SendError, a target resume as a recovery error).
var ErrHubSendFailed = errors.New("execution: accepted hub command send requires account recovery")

// hubSendFailer is implemented by a response that reports a committed command whose send failed, on success
// (the owner returned the failure beside the receipt) or on error (it returned the committed outcome).
type hubSendFailer interface{ HubSendFailed(err error) bool }

// hubCore is what answers commands: a Hub plus the host's error observer. HubServer (socket) and LocalHubPort
// (in process) share it, so both classify failures identically.
type HubCore struct {
	hub     *Hub
	onError atomic.Pointer[func(path string, err error)]
}

// SetErrorObserver installs the host's sink for operation failures. The reply never carries their text (factory
// and SDK errors may embed credentials), so without a host-side record an operator cannot tell why an account
// failed to register. The observer runs on the request goroutine and receives the raw error: the host must keep
// it out of anything it publishes.
func (c *HubCore) SetErrorObserver(observe func(path string, err error)) {
	if observe == nil {
		c.onError.Store(nil)
		return
	}
	c.onError.Store(&observe)
}

// execute runs the command and maps its outcome to the only thing a robot may learn about it: a reply carrying
// fixed flags/codes (ok), or nothing (!ok), which is the generic failure.
func (r hubRoute[Req, Resp]) Execute(ctx context.Context, c *HubCore, req Req) (HubReply[Resp], bool) {
	resp, err := r.serve(ctx, c.hub, req)
	reply := HubReply[Resp]{Result: resp}
	if sf, ok := any(resp).(hubSendFailer); ok && sf.HubSendFailed(err) {
		reply.Fault = &HubFault{SendFailed: true}
		return reply, true
	}
	if err == nil {
		return reply, true
	}
	switch {
	case errors.Is(err, store.ErrPolicyCancellationRecoveryRequired):
		reply.Fault = &HubFault{CancellationRecovery: true}
		return reply, true
	case errors.Is(err, account.ErrLeaseBound):
		reply.Fault = &HubFault{LeaseBound: true}
		return reply, true
	case errors.Is(err, account.ErrPolicyEvidenceChanged):
		reply.Fault = &HubFault{EvidenceChanged: true}
		return reply, true
	case errors.Is(err, ErrSettleProtocol):
		fault := &HubFault{Rejected: hubRejectedSettleProto, SettleHub: account.SettleProtocolVersion}
		var mismatch *SettleProtocolError
		if errors.As(err, &mismatch) {
			fault.SettleClient = mismatch.Client
		}
		return HubReply[Resp]{Fault: fault}, true
	}
	// A caller that gave up (its context is done and the error is that cancellation) is not an owner failure:
	// the command did not fail, the client left. It is still a generic failure to that caller, but it is not
	// reported as a refusal (a restarting robot cancels its in-flight reads).
	if observe := c.onError.Load(); observe != nil && !callerGaveUp(ctx, err) {
		(*observe)("/v1/"+r.name, err)
	}
	if code := HubRejectionCode(err, r.EntryRejections != nil && r.EntryRejections(req)); code != "" {
		return HubReply[Resp]{Fault: &HubFault{Rejected: code}}, true
	}
	return HubReply[Resp]{failureCode: account.HubFailureCode(err)}, false
}

// callerGaveUp reports an error that is only the cancellation of the request's own context.
func callerGaveUp(ctx context.Context, err error) bool {
	cause := ctx.Err()
	return cause != nil && errors.Is(err, cause)
}

// err is the client-side decoding of a reply's fixed flags and codes.
func (f *HubFault) Err() error {
	switch {
	case f == nil:
		return nil
	case f.LeaseBound:
		return account.ErrLeaseBound
	case f.CancellationRecovery:
		return store.ErrPolicyCancellationRecoveryRequired
	case f.Rejected == hubRejectedSettleProto:
		return &SettleProtocolError{Client: f.SettleClient, Hub: f.SettleHub}
	case f.Rejected == HubRejectedVenueMinimum:
		return ledger.ErrVenueMinimum
	case f.Rejected == hubRejectedStaleWriter:
		return account.ErrStaleStrategyWriter
	case account.IsRejectionCode(f.Rejected):
		return hubRejection(f.Rejected)
	case f.Rejected != "":
		return errors.New("execution: hub rejected the command")
	case f.EvidenceChanged:
		return account.ErrPolicyEvidenceChanged
	case f.SendFailed:
		return ErrHubSendFailed
	}
	return nil
}

// decode turns a reply into the caller's result and typed error.
func (r hubRoute[Req, Resp]) Decode(reply HubReply[Resp]) (Resp, error) {
	return reply.Result, reply.Fault.Err()
}

// callHub runs a command through c: over the socket, or directly (on deep copies) for a LocalHubPort.
func CallHub[Req, Resp any](ctx context.Context, c *HubClient, r hubRoute[Req, Resp], req Req) (Resp, error) {
	if c.local != nil {
		return callHubLocal(ctx, c.local, r, req)
	}
	return callHubSocket(ctx, c, r, req)
}

func callHubLocal[Req, Resp any](ctx context.Context, core *HubCore, r hubRoute[Req, Resp], req Req) (Resp, error) {
	var zero Resp
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, hubClientTimeout)
	defer cancel()
	reply, ok := r.Execute(ctx, core, r.cloneReq(req))
	if !ok {
		return zero, account.NewHubFailure(reply.failureCode)
	}
	reply.Result = r.cloneResp(reply.Result)
	return r.Decode(reply)
}
