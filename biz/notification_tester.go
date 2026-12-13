package biz

import (
	"context"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/notify"
)

// NotificationTester runs a delivery test of the channels configured for account and reports one result per
// channel. package rpc provides the implementation (rpc.TestNotifications); the runtime assembly injects it.
type NotificationTester func(ctx context.Context, cfg *config.Config, account string) []notify.NotificationTestResult
