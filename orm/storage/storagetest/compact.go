package storagetest

import (
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// CompactWaitScript replaces the visibility polling loop of a test storage: check runs at most checks times
// without sleeping, so a condition that never holds times out at once.
func CompactWaitScript(checks int) storage.StorageOption {
	return WithVisibilityPoll(ormtest.ScriptedPoll(checks))
}
