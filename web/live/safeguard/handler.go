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
}
