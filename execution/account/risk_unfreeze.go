package account

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// RiskFreeze is the recorded cause of an account risk freeze.
type RiskFreeze = store.RiskFreeze

const failureTextMax = 500

var urlQuery = regexp.MustCompile(`\?[^\s"']+`)

// FailureText is a failure as an operator may read it: one line, without stack or URL query, bounded.
func FailureText(err error) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	var typed *errs.Error
	if errors.As(err, &typed) {
		// the wrapper's own text plus the venue error without its stack
		text = strings.Replace(text, typed.Error(), typed.Short(), 1)
	}
	text, _, _ = strings.Cut(text, "\n")
	text = urlQuery.ReplaceAllString(text, "?...")
	if r := []rune(text); len(r) > failureTextMax {
		text = string(r[:failureTextMax])
	}
	return text
}

// Unfreeze lifts a risk freeze by running what a restart runs: recover the durable orders, fetch settlements and
// reconcile against the venue. The freeze is cleared only by that reconciliation succeeding, so a freeze whose
// cause still holds (cash or position mismatch, unmatched order, unattributed position, unreachable venue) stays
// and its cause is returned. Being an explicit act it also lifts the sticky causes, so the operator has to have
// fixed them. A report worker stopped by the freeze is then started again. by names the operator.
func (b *SharedAccountBorrow) Unfreeze(ctx context.Context, by string) error {
	snapshot, err := b.Snapshot(ctx)
	if err != nil {
		return err
	}
	if snapshot.RiskFrozen {
		if err := b.reverify(ctx); err != nil {
			return fmt.Errorf("execution: the account stays frozen: %w", err)
		}
		if snapshot, err = b.Snapshot(ctx); err != nil {
			return err
		}
		if snapshot.RiskFrozen {
			return errors.New("execution: the account stays frozen: the reconciliation did not lift it")
		}
		log.Warn("execution: the risk freeze was lifted after a successful reconciliation",
			zap.String("account", b.AccountKey().Account), zap.String("by", by))
	}
	if err := b.restartReports(ctx); err != nil {
		return fmt.Errorf("execution: restart private account reports (restart the process): %w", err)
	}
	b.service.NotifyCommitted()
	return nil
}

func (b *SharedAccountBorrow) reverify(ctx context.Context) error {
	if err := b.RecoverPersisted(ctx); err != nil {
		return err
	}
	var recovery interface {
		RecoverCash(context.Context, *SharedAccountBorrow) error
	}
	var now int64
	if err := b.Use(func(s *SharedAccount) error {
		recovery, _ = s.Opts.Adapter.(interface {
			RecoverCash(context.Context, *SharedAccountBorrow) error
		})
		now = s.Opts.Timing.WithDefaults().Clock.NowMS()
		return nil
	}); err != nil {
		return err
	}
	if recovery != nil {
		if err := recovery.RecoverCash(ctx, b); err != nil {
			return err
		}
	}
	return b.reconcile(fmt.Sprintf("operator-unfreeze/%d", now), now, nil, true)
}

// restartReports starts a new report worker in place of a stopped one. An account without a worker, or with a
// running one, is left alone.
func (b *SharedAccountBorrow) restartReports(ctx context.Context) error {
	return b.Use(func(s *SharedAccount) error {
		if s.ReportDone == nil {
			return nil
		}
		select {
		case <-s.ReportDone:
		default:
			return nil
		}
		// The caller has just reconciled with the venue, which is the recovery those hints asked for.
		if s.ReportShutdownErr != nil && !onlyQueuedHints(s.ReportShutdownErr) {
			s.Ready = false
			return s.ReportShutdownErr
		}
		s.ReportShutdownErr = nil
		stream, err := s.openReportStream(b, ctx)
		if err != nil {
			return err
		}
		s.launchReportWorker(stream, s.reportJournal)
		return nil
	})
}

// publishReconciled publishes the result of a successful reconciliation, under the owner. An account that stays
// frozen behind a sticky cause remains unready, exactly as under any other freeze: nothing is planned or sent.
func (s *SharedAccount) publishReconciled(ctx context.Context) error {
	frozen, err := s.AccountStore.RiskFrozen(ctx)
	if err != nil {
		return err
	}
	s.Ready = !frozen
	s.stickyHeld.Store(frozen)
	return nil
}
