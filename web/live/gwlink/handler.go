package gwlink

import (
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/live/orders"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/live/safeguard"
)

type Link struct {
	*common.Core
	*access.Access
	*dashboard.Dashboard
	*orders.Orders
	*portfolio.Portfolio
	*safeguard.Safeguard
}
