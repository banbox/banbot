package storagetest

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
)

func FinStubQueries(t *testing.T, stub *ormtest.FinQuestStub) *storage.Queries {
	t.Helper()
	// poll without sleeping: three probes, then the timeout
	return TestQueries(t, stub, true, WithVisibilityPoll(func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		for i := 0; i < 3; i++ {
			if ok, err := check(); err != nil || ok {
				return ok, err
			}
		}
		return false, nil
	}))
}
