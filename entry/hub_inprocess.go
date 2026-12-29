package entry

import (
	"context"
	"errors"
	"fmt"
	"github.com/banbox/banbot/execution/venue"
	"net"
	"os"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The in-process Hub. A standalone time-series `trade` whose configuration names no hub_socket hosts its Hub inside
// the trading process: serveHub, the function `bot hub` runs, serves a private socket under a fresh private
// directory and a loopback spider listener, and the robot registers with it over that socket exactly as it does
// with an external Hub. There is no second implementation: the account owner, the sender lease (a second process
// on the same account is refused by the lease, whichever process hosts the Hub), persist-before-send, the host
// declaration and its baseline checks, the paper venue with its market stream and funding feed, and the venue
// senders of prod/test are the Hub's. With hub_socket configured the robot uses the Hub that listens there.

// inProcessHubSeams replace the pieces tests cannot open (the database session, the broker SDK).
type inProcessHubSeams struct {
	Session func(ctx context.Context, spec *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error)
	Venue   func(string, map[string]interface{}) (banexg.Venue, *errs.Error)
	Paper   func(*venue.PaperAdapter)
}

// hubSocketConfigured reports whether any traded account names its Hub socket (execution.hub_socket or
// accounts.<name>.hub_socket): the run then uses that external Hub.
func hubSocketConfigured(spec *config.Spec, accounts []string) bool {
	for _, account := range accounts {
		if _, ok := accountExecutionFields(spec.View(), account)["hub_socket"]; ok {
			return true
		}
	}
	return false
}

// hostsHubInProcess is the topology rule of a standalone time-series run: it trades through a Hub (the default
// provider) and no hub_socket is configured.
func (e *LiveEnv) hostsHubInProcess() bool {
	return e.Hub && e.Plan.Engine == config.EngineTimeSeries && !hubSocketConfigured(e.Spec, e.Plan.Accounts)
}

// hubModeOf is the Hub mode a configuration gets, as `validate-config --for live` reports it.
const (
	HubModeInProcess = "in_process"
	HubModeExternal  = "external"
)

// inProcessHub is the running Hub host of one trade run.
type inProcessHub struct {
	cancel context.CancelFunc
	done   chan struct{}
	dir    string

	mu       sync.Mutex
	stopping bool
	result   error
	failures []error
}

// startInProcessHub starts the Hub host and returns once it accepts robots. onExit is called when the host ends
// without being closed (the run must stop: no account can trade without its Hub).
func (e *LiveEnv) startInProcessHub(ctx context.Context, onExit func(error)) (*inProcessHub, error) {
	dir, err := os.MkdirTemp("", "banhub-")
	if err != nil {
		return nil, err
	}
	hubCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	h := &inProcessHub{cancel: cancel, done: make(chan struct{}), dir: dir}
	var seams inProcessHubSeams
	if e.hubSeams != nil {
		seams = *e.hubSeams
	}
	open := seams.Session
	if open == nil {
		open = func(parent context.Context, spec *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error) {
			return openExplicitEntrySessionFromSpecContext(parent, e.Options.Process, spec, "hub")
		}
	}
	session, original, openErr := open(hubCtx, e.Spec)
	if openErr != nil {
		cancel()
		_ = os.RemoveAll(dir)
		return nil, openErr
	}
	spiderAddr := "127.0.0.1:0"
	if configured := session.runSpec.View().SpiderAddr; configured != "" && configured != "127.0.0.1:6789" {
		spiderAddr = configured
	}
	ready := make(chan [2]string, 1)
	serve := hubServe{
		Socket:     filepath.Join(dir, "h.sock"),
		SpiderAddr: spiderAddr,
		NewVenue:   seams.Venue,
		OnPaper:    seams.Paper,
		Accounts:   append([]string{}, e.Plan.Accounts...),
		Ready:      func(socket, bound string) { ready <- [2]string{socket, bound} },
		OnFailure: func(operation string, cause error) {
			h.mu.Lock()
			h.failures = append(h.failures, errors.New(operation+": "+cause.Error()), cause)
			h.mu.Unlock()
		},
	}
	goroutine.Go(hubCtx, "entry.inProcessHub", func() {
		serveErr := serveHub(session, original, serve)
		session.close()
		// A cancelled run (SIGINT/SIGTERM) stops every process of the root, the Hub's too, possibly before the run
		// closes it: the Hub then ends cleanly or with that bare cancellation, which is the requested stop.
		requested := ctx.Err() != nil && (serveErr == nil || serveErr.Unwrap() == context.Canceled)
		h.mu.Lock()
		if serveErr != nil && !requested {
			h.result = fmt.Errorf("%w", serveErr)
		}
		stopping := h.stopping || requested
		result := h.result
		h.mu.Unlock()
		close(h.done)
		// a stop signal ends the Hub and the run together: that is not a failure of the Hub
		if !stopping && ctx.Err() == nil && onExit != nil {
			if result == nil {
				result = errors.New("the in-process Hub stopped")
			}
			onExit(result)
		}
	})
	select {
	case bound := <-ready:
		e.hostHub(bound[0], bound[1])
		return h, nil
	case <-h.done:
		h.mu.Lock()
		result := h.result
		h.mu.Unlock()
		_ = os.RemoveAll(dir)
		if result == nil {
			result = errors.New("the in-process Hub stopped before it accepted robots")
		}
		return nil, result
	case <-ctx.Done():
		h.Close()
		return nil, ctx.Err()
	}
}

// hostHub points the run at the hosted Hub: the robots connect to its private socket and to its spider listener
// (spider_addr) like they do to an external Hub. The loaded configuration is not changed.
func (e *LiveEnv) hostHub(socket, spiderAddr string) {
	e.hostedSocket = socket
	e.Spec = e.Spec.Derive(func(c *config.Config) { c.SpiderAddr = spiderAddr })
	log.Info("hosting the Hub in-process", zap.String("spider", spiderAddr))
}

// Close stops the Hub host after the robots are gone: accounts shut down in the Hub's own order and the private
// directory is removed. The result is the host's own failure, if any.
func (h *inProcessHub) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	h.stopping = true
	h.mu.Unlock()
	h.cancel()
	<-h.done
	removeErr := os.RemoveAll(h.dir)
	h.mu.Lock()
	defer h.mu.Unlock()
	return errors.Join(h.result, removeErr)
}

// Failures are the reasons the Hub gave for the operations it refused: a robot only learns that an operation
// failed, the host process keeps the reason private; in-process the run reports them (a held sender lease is
// store.ErrLeaseHeld here).
func (h *inProcessHub) Failures() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return errors.Join(h.failures...)
}

// freeLoopbackAddr is an unused loopback listener address (tests).
func freeLoopbackAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}
