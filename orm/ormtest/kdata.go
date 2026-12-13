package ormtest

import (
	"strings"
	"testing"

	"github.com/banbox/banexg/errs"
)

// skipIfExchangeUnreachable skips a test whose only dependency on the outside world, the live exchange REST API,
// failed (offline, geo-blocked HTTP 451, ...); any other error stays a failure.
func SkipIfExchangeUnreachable(t *testing.T, err *errs.Error) {
	t.Helper()
	if err == nil {
		return
	}
	if err.Code == errs.CodeNetFail || strings.Contains(err.Message(), "exchange request failed") {
		t.Skipf("live exchange is not reachable from this host: %v", err)
	}
}
