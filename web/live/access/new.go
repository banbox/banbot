package access

import "github.com/banbox/banbot/web/live/common"

// New builds the authentication and connect-token handlers over the shared core.
func New(core *common.Core) *Access { return &Access{Core: core} }
