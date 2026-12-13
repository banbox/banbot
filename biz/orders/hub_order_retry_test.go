package orders

import (
	"context"
	"errors"
	"github.com/banbox/banbot/execution/account"
	"testing"
	"time"
)

func TestRetryHubRetriesTransientFailures(t *testing.T) {
	old := HubRetryBase
	HubRetryBase = time.Millisecond
	defer func() { HubRetryBase = old }()
	m := &HubOrderMgr{Ctx: context.Background()}
	calls := 0
	err := m.retryHub("test", false, func() error {
		calls++
		if calls < 4 {
			return account.ErrHubOperationFailed
		}
		return nil
	})
	if err != nil || calls != 4 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
	permanent := errors.New("permanent")
	calls = 0
	if err = m.retryHub("test", false, func() error { calls++; return permanent }); err != permanent || calls != 1 {
		t.Fatalf("permanent error retried: err=%v calls=%d", err, calls)
	}
	calls = 0
	if err = m.retryHub("test", true, func() error { calls++; return account.ErrHubRequestFailed }); !errors.Is(err, account.ErrHubRequestFailed) || calls != 1 {
		t.Fatalf("once mode retried: err=%v calls=%d", err, calls)
	}
}

func TestRetryHubStopsWhenManagerStops(t *testing.T) {
	old := HubRetryBase
	HubRetryBase = time.Millisecond
	defer func() { HubRetryBase = old }()
	ctx, cancel := context.WithCancel(context.Background())
	m := &HubOrderMgr{Ctx: ctx}
	calls := 0
	err := m.retryHub("test", false, func() error {
		if calls++; calls == 3 {
			cancel()
		}
		return account.ErrHubRequestFailed
	})
	if !errors.Is(err, account.ErrHubRequestFailed) || calls != 3 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
