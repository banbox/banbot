package orders

import (
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
)

type Orders struct {
	*common.Core
	*portfolio.Portfolio
}
