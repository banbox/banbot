package cmdkit

import (
	"strings"
	"testing"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banexg/errs"
)

func TestClassifyUnmanagedPositions(t *testing.T) {
	got, _ := ClassifyError(&exacct.UnmanagedPositionsError{Positions: 2, Err: errs.NewMsg(errs.CodeNetFail, "unexpected EOF")})
	if got.Code != "net_error" || got.Detail != DetailPositionsUnmanaged || !strings.HasPrefix(got.Message, "2 open position(s) are UNMANAGED") {
		t.Fatalf("%+v", got)
	}
}
