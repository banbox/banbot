package ormtest

import (
	"github.com/banbox/banexg"
)

// testExchange is the exchange session built from the loaded configuration by
// the integration bootstrap helpers (initApp, initSeriesRepoTestApp). Tests
// pass it explicitly; there is no process-wide default exchange.
var TestExchange banexg.BanExchange
