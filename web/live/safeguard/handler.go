package safeguard

import (
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
)

type Safeguard struct {
	*common.Core
	*access.Access
	Proposals *ScriptProposals
	// configEditor holds the pending previews of the restart-time configuration editor.
	ConfigEditor *ConfigEditor
}
