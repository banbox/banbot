package storage

import (
	"context"

	"github.com/banbox/banbot/orm/qdbx"
)

// withScriptedPoll lets every QuestDB visibility wait check at most checks times and never sleep.
func WithScriptedPoll(checks int) StorageOption {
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
