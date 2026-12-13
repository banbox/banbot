package live

import (
	"context"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/gwlink"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/gofiber/fiber/v2"
)

// The exported surface of the live API: thin forwarders to the domain packages.

type (
	// AuthClaims are the claims of a dashboard login token.
	AuthClaims = access.AuthClaims
	// FnAccCB is a handler bound to one account.
	FnAccCB = common.FnAccCB
	// GroupItem and GroupSta are the grouped closed-order statistics of the account reads.
	GroupItem = portfolio.GroupItem
	GroupSta  = portfolio.GroupSta
)

// CreateAuthToken signs a dashboard login token.
func CreateAuthToken(user string, secret string, expHours float64) (string, error) {
	return access.CreateAuthToken(user, secret, expHours)
}

// RegisterGatewayLink starts the outbound fleet-gateway link of one robot and stops it when ctx ends.
func RegisterGatewayLink(ctx context.Context, deps *biz.RuntimeDeps, cfg config.GatewayLinkConfig) error {
	return gwlink.RegisterGatewayLink(ctx, deps, cfg)
}

// RegisterGatewayReadAPI mounts the dedicated gateway transport for one robot.
func RegisterGatewayReadAPI(router fiber.Router, deps *biz.RuntimeDeps, cfg config.GatewayReadConfig) error {
	return gwlink.RegisterGatewayReadAPI(router, deps, cfg)
}
