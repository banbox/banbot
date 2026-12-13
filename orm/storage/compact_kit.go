package storage

import (
	"context"

	"github.com/banbox/banbot/orm/qdbx"
)

// compactWaitScript replaces the visibility polling loop of a test storage: check runs at most checks times
// without sleeping, so a condition that never holds times out at once.
func CompactWaitScript(checks int) StorageOption {
	return WithVisibilityPoll(func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		for i := 0; i < checks; i++ {
			ok, err := check()
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	})
}
