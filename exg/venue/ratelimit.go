package venue

import (
	"errors"
	"time"

	"github.com/banbox/banexg/errs"
)

// DefaultRateLimitPause is the back-off of a rate limit that carries no Retry-After.
const DefaultRateLimitPause = 30 * time.Second

// RateLimitPause is the back-off a rate-limit error asks for: the venue's Retry-After when banexg carries it,
// else DefaultRateLimitPause; 0 when err is neither a rate limit nor a temporary ban.
func RateLimitPause(err error) time.Duration {
	var e *errs.Error
	if !errors.As(err, &e) || e == nil || e.Code != errs.CodeRateLimit && e.Code != errs.CodeTemporarilyBanned {
		return 0
	}
	if seconds, ok := e.Data.(int64); ok && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return DefaultRateLimitPause
}
