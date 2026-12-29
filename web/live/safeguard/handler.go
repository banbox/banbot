package safeguard

import (
	"sync"

	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
)

type Safeguard struct {
	*common.Core
	*access.Access
	Proposals *ScriptProposals
	// configEditor holds the pending previews of the restart-time configuration editor.
	ConfigEditor *ConfigEditor

	// killStop unbinds the kill switch state file of this handler set (InitKillSwitch).
	killMu   sync.Mutex
	killStop func()

	// repairs counts the alignments and unfreezes running per account: the account cannot be read meanwhile.
	repairMu sync.Mutex
	repairs  map[string]map[string]int
}

// repairing marks a repair of the account's freeze as running until the returned function is called.
func (h *Safeguard) repairing(account, kind string) func() {
	h.repairMu.Lock()
	defer h.repairMu.Unlock()
	if h.repairs == nil {
		h.repairs = map[string]map[string]int{}
	}
	if h.repairs[account] == nil {
		h.repairs[account] = map[string]int{}
	}
	h.repairs[account][kind]++
	return sync.OnceFunc(func() {
		h.repairMu.Lock()
		defer h.repairMu.Unlock()
		if h.repairs[account][kind]--; h.repairs[account][kind] <= 0 {
			delete(h.repairs[account], kind)
		}
	})
}

// runningRepair is "align" or "unfreeze" while such a repair of the account runs, else empty.
func (h *Safeguard) runningRepair(account string) string {
	h.repairMu.Lock()
	defer h.repairMu.Unlock()
	for _, kind := range []string{"align", "unfreeze"} {
		if h.repairs[account][kind] > 0 {
			return kind
		}
	}
	return ""
}
