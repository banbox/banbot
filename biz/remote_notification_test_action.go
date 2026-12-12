package biz

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banexg/errs"
)

const RemoteActionTestNotifications = "test_notifications"

// NotificationTester runs a delivery test of the channels configured for account and reports one result per
// channel. package rpc provides the implementation (rpc.TestNotifications); the runtime assembly injects it.
type NotificationTester func(ctx context.Context, cfg *config.Config, account string) []notify.NotificationTestResult

var notificationTestBatch sync.Mutex

// TestNotifications dispatches a settings-page test through the remote
// command service with a fixed payload and a required idempotency key.
func (s *RemoteCommandService) TestNotifications(ctx context.Context, actor, account, key string) (*RemoteCommandResult, *errs.Error) {
	if ctx == nil || actor == "" || key == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "notification test requires an actor and an idempotency key")
	}
	return s.Run(RemoteCommand{
		Source: RemoteSourceWeb, Actor: actor, Account: account, Action: RemoteActionTestNotifications,
		Idempotency: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), notificationContext: ctx,
	})
}

func (s *RemoteCommandService) runNotificationTest(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if cmd.Source != RemoteSourceWeb || cmd.notificationContext == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "notification tests require the web settings command")
	}
	if !notificationTestBatch.TryLock() {
		return nil, errs.NewMsg(core.ErrOutOfResource, "another notification test is in progress")
	}
	defer notificationTestBatch.Unlock()

	var cfg *config.Config
	if s.deps != nil {
		cfg = s.deps.ConfigView()
	}
	if s.deps == nil || s.deps.NotificationTester == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "notification tests are not available in this runtime")
	}
	return &RemoteCommandResult{Notifications: s.deps.NotificationTester(cmd.notificationContext, cfg, cmd.Account)}, nil
}
