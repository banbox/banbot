package entry

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// A live run is supervised in two ways. A superseded placement lease ends it (internal/botlease). A run that
// cannot start because the venue does not answer, while its account ledger holds positions, keeps trying for
// startOutageBudget: nothing watches their software stops until it is up. A run that fails with positions in
// its ledger says that they are unmanaged.

var (
	// startOutageBudget bounds the start retries of a run with open positions. It is longer than a process
	// manager's minimum uptime, so that the manager's restart goes on retrying after it, and shorter than the
	// grace a supervisor gives a new process to answer.
	startOutageBudget = 210 * time.Second
	startRetryFirst   = 2 * time.Second
	startRetryMax     = 30 * time.Second
)

// runSupervised runs env until it ends, under the lease of this process. Every start attempt gets a fresh copy
// of env.
func runSupervised(ctx context.Context, env *LiveEnv, run func(context.Context, *LiveEnv) error) error {
	guard := env.lease
	if guard == nil {
		guard = botlease.Process()
	}
	if guard.Superseded() {
		return botlease.ErrSuperseded
	}
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watched := make(chan struct{})
	goroutine.Go(ctx, "entry.runSupervised", func() {
		defer close(watched)
		guard.Watch(ctx, time.Second, cancel)
	})
	defer func() { cancel(); <-watched }()
	pristine := *env
	budget, stopBudget := context.WithTimeout(context.Background(), startOutageBudget)
	defer stopBudget()
	deadline, _ := budget.Deadline()
	delay := startRetryFirst
	var err error
	for attempt := 1; ; attempt++ {
		*env = pristine
		err = run(ctx, env)
		started := env.Session != nil && env.Session.started.Load()
		if err == nil || started || ctx.Err() != nil || !transientStartError(err) || time.Until(deadline) < delay {
			break
		}
		// counted after the attempt: preparing it decided which ledgers this process owns
		held := env.heldPositions(ctx)
		if held == 0 {
			break
		}
		text := fmt.Sprintf("the start waits for the venue (attempt %d): %d open position(s) are not watched until it succeeds", attempt, held)
		log.Warn(text, zap.Duration("retry_in", delay), zap.Error(err))
		botstatus.Set(botstatus.StartWaiting, "", text, map[string]any{"attempt": attempt, "positions": held})
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		if ctx.Err() != nil {
			break
		}
		delay = min(delay*2, startRetryMax)
	}
	botstatus.Clear(botstatus.StartWaiting, "")
	if guard.Superseded() {
		return errors.Join(botlease.ErrSuperseded, err)
	}
	if err == nil || cleanStop(parent, err) {
		return err
	}
	var unmanaged *exacct.UnmanagedPositionsError
	if !errors.As(err, &unmanaged) {
		// read again: the run may have opened or closed positions
		countCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer done()
		if count := env.heldPositions(countCtx); count > 0 {
			unmanaged = &exacct.UnmanagedPositionsError{Positions: count, Err: err}
			log.Error("the run is ending with open positions: they are now UNMANAGED", zap.Int("positions", count), zap.Error(err))
			err = unmanaged
		}
	}
	if unmanaged != nil {
		botstatus.Set(botstatus.PositionsUnmanaged, "", fmt.Sprintf("%d open position(s) are UNMANAGED, their software stops are not watched", unmanaged.Positions),
			map[string]any{"positions": unmanaged.Positions})
	}
	return err
}

// markStarted records that a robot of the run reached its trading loop.
func (s *explicitEntrySession) markStarted() {
	s.started.Store(true)
	botstatus.Clear(botstatus.StartWaiting, "")
	botstatus.Clear(botstatus.PositionsUnmanaged, "")
}

// heldPositions counts the open lots of the run's accounts in the ledgers this process owns: those of the Hub it
// hosts, or of its embedded accounts. An external Hub keeps watching its own.
func (e *LiveEnv) heldPositions(ctx context.Context) (held int) {
	if e.Spec == nil || e.Spec.View() == nil || e.Hub && !e.hostsHubInProcess() {
		return 0
	}
	root := filepath.Join(e.Spec.DataDir(), "execution")
	var paths []string
	if e.Hub {
		statuses, err := hub.ReadRecoveryRegistry(filepath.Join(root, "accounts.json"))
		if err != nil {
			log.Warn("read the account registry fail: open positions unknown", zap.Error(err))
			return 0
		}
		for _, row := range statuses {
			if slices.Contains(e.Plan.Accounts, row.Account.Account) {
				paths = append(paths, hubLedgerPath(root, row.Account))
			}
		}
	} else {
		for _, account := range e.Plan.Accounts {
			found, _ := filepath.Glob(filepath.Join(root, "ledgers", "*", "*", pathSegment(account), "ledger.db"))
			paths = append(paths, found...)
		}
	}
	for _, path := range paths {
		count, err := store.ReadOpenLots(ctx, path)
		if err != nil {
			log.Warn("read open positions fail", zap.Error(err))
		}
		held += count
	}
	return held
}

// transientStartError reports a start that failed because the venue or the order owner did not answer.
func transientStartError(err error) bool {
	if exacct.AuthError(err) {
		return false
	}
	var typed *errs.Error
	if errors.As(err, &typed) && typed != nil {
		switch typed.Code {
		case errs.CodeConnectFail, errs.CodeWsReadFail, errs.CodeInvalidResponse:
			return true
		}
	}
	return errors.Is(err, exacct.ErrHubRequestFailed) || exacct.TransientAccountReadError(err)
}
