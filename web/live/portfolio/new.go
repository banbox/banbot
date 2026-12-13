package portfolio

import "github.com/banbox/banbot/web/live/common"

// New builds the account read handlers (balance, equity, positions, statistics).
func New(core *common.Core) *Portfolio { return &Portfolio{Core: core} }
