package access

import (
	"context"

	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/op"
)

func McpIdentity(ctx context.Context) (op.Principal, error) {
	identity, ok := op.PrincipalFrom(ctx)
	if !ok || identity.Account == "" || identity.Actor == "" {
		return op.Principal{}, common.LiveToolError("authorization", "account", "an authenticated account is required")
	}
	return identity, nil
}
