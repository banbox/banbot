package entry

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/lifecycle"
)

func (s *explicitEntrySession) openRobotLifecycle(snapshot *config.Spec, account ledger.AccountKey) *lifecycle.Journal {
	if snapshot == nil || snapshot.View() == nil || snapshot.DataDir() == "" || s.noLifecycle {
		return nil
	}
	cfg := snapshot.View()
	identity, _ := json.Marshal([]string{cfg.Name, cfg.Env, account.VenueSessionIdentity, account.Account, account.SettlementDomain})
	name := fmt.Sprintf("%x.json", sha256.Sum256(identity))
	dir := filepath.Join(snapshot.DataDir(), "execution", "robot-lifecycle")
	if os.MkdirAll(dir, 0700) != nil {
		return nil
	}
	journal := lifecycle.Open(filepath.Join(dir, name))
	journal.Record("startup", "started")
	return journal
}

// A panic leaves the run open so the next launch can report the interruption.
func finishRobotLifecycle(journal *lifecycle.Journal, result *error) {
	if value := recover(); value != nil {
		journal.Record("error", "failed")
		panic(value)
	}
	journal.BeginStop()
	journal.Finish(*result)
}
