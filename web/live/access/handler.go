package access

import (
	"sync"

	"github.com/banbox/banbot/web/live/common"
)

// Access is the authentication handler set of one live server. It owns the abuse-control state (login and strat-call
// limiters, proof-of-work state, dummy bcrypt hashes); that state lives and dies with the handler set.
type Access struct {
	*common.Core

	guardMu     sync.Mutex
	loginGuard  *loginGuard
	stratGuard  *loginGuard
	powMu       sync.Mutex
	pow         *powState
	dummyHashMu sync.Mutex
	dummyHashes map[int][]byte
}
