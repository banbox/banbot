package safeguard

import (
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
)

// New builds the approval, kill-switch, script pre-authorization and configuration-edit handlers.
func New(core *common.Core, acc *access.Access) *Safeguard {
	return &Safeguard{Core: core, Access: acc,
		Proposals:    &ScriptProposals{Items: map[string]*ScriptPending{}, Now: time.Now},
		ConfigEditor: &ConfigEditor{Previews: make(map[string]ConfigEditPreview), Write: config.WriteConfigAtomic}}
}
