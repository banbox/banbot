package account

import (
	"context"
	"time"

	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// bindOrderHalt connects the account's guard to its store: the stored halt is restored (an unreadable record
// fails the start: an account that cannot tell whether it was halted must not send), and a trip is stored before
// the tripping order is refused.
func (s *SharedAccount) BindOrderHalt(ctx context.Context) error {
	// a trip is stored even when ctx has ended by then: the halt must outlive the process
	detached := context.WithoutCancel(ctx)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rec, err := s.AccountStore.LoadOrderHalt(ctx)
	if err != nil {
		return err
	}
	if rec.Halted {
		s.Guard.restore(rec.Halt())
		log.Error("execution: the account was halted by the order-rate guard before the restart and stays halted until it is reset",
			zap.String("account", s.Owner.Token().Key.Account), zap.String("state", rec.Halt().String()))
	}
	s.Guard.OnTrip = func(h store.OrderHalt) {
		log.Error("execution: the order-rate guard tripped: the account stops sending orders until it is reset",
			zap.String("account", s.Owner.Token().Key.Account), zap.String("state", h.String()))
		s.haltMu.Lock()
		defer s.haltMu.Unlock()
		if !s.Guard.State().Halted {
			return // reset between the trip and this write
		}
		ctx, cancel := context.WithTimeout(detached, 10*time.Second)
		defer cancel()
		if err := s.AccountStore.SaveOrderHalt(ctx, store.OrderHaltRecord{Halted: true, SinceMS: h.SinceMS, Sent: h.Sent, Limit: h.Limit,
			WindowMS: h.Window.Milliseconds(), Reason: h.Reason}); err != nil {
			log.Error("execution: the order halt could not be stored: a restart would send again", zap.String("account", s.Owner.Token().Key.Account), zap.Error(err))
		}
	}
	return nil
}

// ResetOrderHalt clears a tripped order-rate guard (an operator action after the cause was fixed) and stores the
// cleared state with the time and the operator. The stored state is cleared first: a failed write keeps the account
// halted and returns the error. Resetting an account that is not halted is a no-op.
func (s *SharedAccount) ResetOrderHalt(ctx context.Context, by string) error {
	s.haltMu.Lock()
	defer s.haltMu.Unlock()
	if !s.Guard.State().Halted {
		return nil
	}
	if err := s.AccountStore.SaveOrderHalt(ctx, store.OrderHaltRecord{ResetAtMS: s.Opts.Timing.Clock.NowMS(), ResetBy: by}); err != nil {
		return err
	}
	s.Guard.Reset()
	log.Warn("execution: the order halt was reset", zap.String("account", s.Owner.Token().Key.Account), zap.String("by", by))
	return nil
}
