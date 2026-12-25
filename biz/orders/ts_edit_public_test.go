package orders

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// The reason of a failed stop change reaches the status file, the rule journal and the strategy: no stack in it.
func TestStopEditReasonCarriesNoStack(t *testing.T) {
	m := &TSOrderMgr{}
	m.editFailed(991, ormo.OdInfoStopLoss, errs.NewMsg(errs.CodeRunTime, "venue said no"))
	for _, c := range botstatus.Conditions() {
		if c.Code != botstatus.StopEditFailed || c.Key != "991" {
			continue
		}
		reason, _ := c.Params["reason"].(string)
		if !strings.HasSuffix(reason, "venue said no") {
			t.Fatalf("reason = %q", reason)
		}
		return
	}
	t.Fatal("no stop_edit_failed condition")
}
