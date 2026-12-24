package runtime

import (
	"context"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/llm/advice"
)

// Postures and reviews share the provider account, and a posture that cannot be had stops new entries in mode paper.
// Postures therefore always come first: reviews stand down, and the calls under way are cancelled, whenever the
// postures need the provider.

const (
	// reviewQuotaCooldown is how long no review is asked after the provider refused either engine for its rate or quota.
	reviewQuotaCooldown = 15 * time.Minute
	reviewGuardEvery    = 20 * time.Millisecond
)

// Why reviews stand down; also keys of AdviceReviewStatus.Skipped.
const (
	reviewStandQuota   = "provider_quota"
	reviewStandFailing = "posture_failing"
	reviewStandRound   = "posture_priority"
	reviewStandMissing = "posture_missing"
)

// quotaRefusal reports whether a call failed because the provider refused it for a rate limit, a quota or overload.
// The text is the one of llm's status errors.
func quotaRefusal(rec advice.Record) bool {
	if rec.Status != advice.StatusError {
		return false
	}
	text := strings.ToLower(rec.Error)
	for _, mark := range []string{"status 429", "status 529", "rate limit", "rate_limit", "quota", "too many requests", "overloaded"} {
		if strings.Contains(text, mark) {
			return true
		}
	}
	return false
}

// noteQuota starts the cool-down of the reviews when a call was refused for the rate or quota of the provider.
func (s *adviceSupervisor) noteQuota(rec advice.Record) {
	if !quotaRefusal(rec) {
		return
	}
	now := s.clock()
	s.mu.Lock()
	s.quotaUntil = now + reviewQuotaCooldown.Milliseconds()
	s.mu.Unlock()
}

// postureTrouble says why the postures need the provider to themselves at the moment, "" when they do not. Pushed
// postures call no model, so only the provider refusing calls holds reviews back then.
func (s *adviceSupervisor) postureTrouble(nowMS int64) string {
	s.mu.Lock()
	cooling := nowMS < s.quotaUntil && s.quotaUntil-nowMS <= reviewQuotaCooldown.Milliseconds()
	failing, running := len(s.failing) > 0, s.running
	s.mu.Unlock()
	switch {
	case cooling:
		return reviewStandQuota
	case s.source != config.PostureBuiltin:
		return ""
	case failing:
		return reviewStandFailing
	case running:
		return reviewStandRound
	case len(s.uncovered(nowMS)) > 0:
		return reviewStandMissing
	}
	return ""
}

// guarded runs call with a context that ends as soon as reviews have to stand down, and says why if they had to.
func (r *adviceReviewer) guarded(ctx context.Context, call func(context.Context)) string {
	var stood string
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop, done := make(chan struct{}), make(chan struct{})
	goroutine.Detached("runtime.advice review guard", func() {
		defer close(done)
		every := time.NewTicker(reviewGuardEvery)
		defer every.Stop()
		for {
			select {
			case <-stop:
				return
			case <-every.C:
			}
			if stood = r.s.postureTrouble(r.s.clock()); stood != "" {
				cancel()
				return
			}
		}
	})
	func() {
		defer func() {
			close(stop)
			<-done
		}()
		call(ctx)
	}()
	return stood
}
