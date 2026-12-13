package biz

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/hub"
)

func TestRetryHubRetriesTransientFailures(t *testing.T) {
	old := hubRetryBase
	hubRetryBase = time.Millisecond
	defer func() { hubRetryBase = old }()
	m := &HubOrderMgr{ctx: context.Background()}
	calls := 0
	err := m.retryHub("test", false, func() error {
		calls++
		if calls < 4 {
			return hub.ErrHubOperationFailed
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
	if err = m.retryHub("test", true, func() error { calls++; return hub.ErrHubRequestFailed }); !errors.Is(err, hub.ErrHubRequestFailed) || calls != 1 {
		t.Fatalf("once mode retried: err=%v calls=%d", err, calls)
	}
}

func TestRetryHubStopsWhenManagerStops(t *testing.T) {
	old := hubRetryBase
	hubRetryBase = time.Millisecond
	defer func() { hubRetryBase = old }()
	ctx, cancel := context.WithCancel(context.Background())
	m := &HubOrderMgr{ctx: ctx}
	calls := 0
	err := m.retryHub("test", false, func() error {
		if calls++; calls == 3 {
			cancel()
		}
		return hub.ErrHubRequestFailed
	})
	if !errors.Is(err, hub.ErrHubRequestFailed) || calls != 3 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
