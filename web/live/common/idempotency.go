package common

import (
	"context"

	"github.com/banbox/banbot/web/op"
)

// idempotencyKey is the key of a write: the input field, else the Idempotency-Key header of the request.
func IdempotencyKey(ctx context.Context, field string) string {
	if field != "" {
		return field
	}
	p, _ := op.PrincipalFrom(ctx)
	return p.IdempotencyKey
}
