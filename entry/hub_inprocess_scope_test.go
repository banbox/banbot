package entry

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// The data directory, and so the recovery manifest, is shared by every run of a host (a hosting site runs the bots of
// different users on one worker). The in-process Hub of one run must not name the accounts of the others, and must
// keep their records for their own recovery.
func TestInProcessHubNamesOnlyItsOwnRecoveryAccounts(t *testing.T) {
	r := newInprocRun(t, "dry_run", "")
	root := filepath.Join(r.spec.DataDir(), "execution")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	record := func(account string) string {
		return fmt.Sprintf(`{"Account":{"VenueSessionIdentity":"binance/linear/dry_run","Account":%q,"SettlementDomain":"USD"},"Env":"dry_run","State":"waiting_authentication"}`, account)
	}
	path := filepath.Join(root, "accounts.json")
	if err := os.WriteFile(path, []byte("["+record("otherbot")+","+record("default")+"]"), 0o600); err != nil {
		t.Fatal(err)
	}
	core, logs := observer.New(zap.DebugLevel)
	old := log.L()
	log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Core: core, Level: zap.NewAtomicLevelAt(zap.DebugLevel)})
	defer log.ReplaceGlobals(old, &log.ZapProperties{Core: old.Core(), Level: zap.NewAtomicLevelAt(zap.InfoLevel)})
	if err := r.runUntilFilled(r.env()); err != nil {
		t.Fatal(err)
	}
	own := false
	for _, entry := range logs.All() {
		line := entry.Message + " " + fmt.Sprint(entry.ContextMap())
		if strings.Contains(line, "otherbot") {
			t.Fatalf("the run log names another run's account: %s", line)
		}
		own = own || strings.HasPrefix(entry.Message, "hub knows a dry_run account ") && strings.Contains(line, "default")
	}
	if !own {
		t.Fatal("the run's own recovery record was not reported")
	}
	saved, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(saved), "otherbot") {
		t.Fatalf("another run's recovery record was not kept: %s %v", saved, err)
	}
}
