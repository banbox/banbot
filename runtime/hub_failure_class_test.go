package runtime

import (
	"context"
	"errors"
	"strings"
	"testing"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg/errs"
)

// The class of an owner failure reaches the robot through the socket: a code, never the error's text.
func TestHubFailureClassCrossesTheSocket(t *testing.T) {
	f := newHubTSFixture(t, nil)
	f.owner.quote = func(string, int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{}, errs.NewMsg(errs.CodeTimeout, "secret=abc i/o timeout")
	}
	_, err := f.client.VisibleQuote(context.Background(), f.owner.key, "BTC")
	var typed *errs.Error
	if !errors.Is(err, exacct.ErrHubOperationFailed) || !errors.As(err, &typed) || typed.Code != errs.CodeTimeout || strings.Contains(err.Error(), "secret") {
		t.Fatalf("got %v", err)
	}
}
