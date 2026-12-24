package dashboard

import (
	"github.com/banbox/banbot/web/live/advice"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/orders"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/live/safeguard"
)

type Dashboard struct {
	*common.Core
	*orders.Orders
	*portfolio.Portfolio
	*safeguard.Safeguard

	Advice *advice.API
}
