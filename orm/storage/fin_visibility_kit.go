package storage

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
)

func FinStubQueries(t *testing.T, stub *orm.FinQuestStub) *Queries {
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
