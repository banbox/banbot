package entry

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

type unreachableVenue struct{ *entryFakeVenue }

func (unreachableVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	return nil, errs.NewMsg(errs.CodeNetFail, "no route")
}

// A back-test the workspace runs as a child process must not need the exchange when the server does not: it goes
// offline (stored instrument master) when a market table cannot be loaded, and only then.
func TestOfflineIfUnreachable(t *testing.T) {
	cfg := &config.Config{Env: core.RunEnvDryRun, Markets: map[string]*config.MarketConfig{
		"crypto": {Venue: "fxc", Type: banexg.MarketLinear, Profile: "crypto", Quote: []string{"USDT"}},
	}}
	snapshot := config.NewSpecWithDirs(cfg, t.TempDir(), "")
	for name, down := range map[string]bool{"reachable": false, "unreachable": true} {
		session := &explicitEntrySession{process: runtime.NewProcess(), ctx: context.Background(), logger: zap.NewNop(),
			newVenue: func(string, map[string]interface{}) (banexg.Venue, *errs.Error) {
				venue := newEntryFakeVenue("fxc", banexg.MarketLinear)
				if down {
					return unreachableVenue{venue}, nil
				}
				return venue, nil
			}}
		if err := session.offlineIfUnreachable(snapshot); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if session.netDisable != down {
			t.Fatalf("%s: netDisable = %v", name, session.netDisable)
		}
		session.close()
	}
}
