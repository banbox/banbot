package rpc

import (
	"context"
	"fmt"
	"maps"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
)

// Channel is one notification destination (WeWork, email, Telegram, ...).
// Lifecycle: Send is valid from construction (messages queue); Start begins
// delivery; Close stops admission and waits for the workers, bounded by ctx
// (a cancelled ctx only signals the stop and returns at once; a later Close
// with a live ctx completes the wait).
type Channel interface {
	GetName() string
	IsDisable() bool
	// Send queues payload (the rendered template) for delivery; false when
	// the channel filters or rejects it.
	Send(msgType string, account string, payload map[string]string) bool
	Start(ctx context.Context) error
	Close(ctx context.Context) error
}

// Mailer sends one email through the runtime's SMTP settings.
type Mailer func(subject, body, recipient string) error

// Deps are the runtime services a channel factory may use.
type Deps struct {
	// Session is the owning notification session (bot commands read runtime state from it).
	Session *Session
	// Mailer overrides the SMTP sender of email channels; nil uses the process mail sender.
	Mailer Mailer
}

// Factory builds one channel from its `rpc_channels` item.
type Factory func(deps Deps, name string, item map[string]interface{}) (Channel, error)

var channelFactories = registry.New[string, Factory]("rpc.channel")

// RegisterChannel registers a channel type (the `type` of an rpc_channels
// item). It panics on a duplicate type and is meant for init functions.
func RegisterChannel(chlType string, factory Factory) {
	channelFactories.MustRegister(chlType, factory)
}

func buildChannel(deps Deps, name string, item map[string]interface{}) (chl Channel, err error) {
	chlType := utils.GetMapVal(item, "type", "")
	factory, ok := channelFactories.Lookup(chlType)
	if !ok {
		return nil, fmt.Errorf("RPCChannel not support: %v", chlType)
	}
	defer func() {
		if r := recover(); r != nil {
			chl, err = nil, fmt.Errorf("rpc_channels.%s: %v", name, r)
		}
	}()
	return factory(deps, name, item)
}

// buildChannels builds the channels of cfg plus the per-account overrides in accounts.
func buildChannels(deps Deps, cfg *config.Config, accounts map[string]*config.AccountConfig) ([]Channel, *errs.Error) {
	if len(cfg.RPCChannels) == 0 {
		log.Info("no channels, skip send rpc msg")
		return nil, nil
	}
	// 解析accounts中的rpc配置
	accChls := make([]map[string]interface{}, 0)
	for accName, acc := range accounts {
		if acc.NoTrade {
			continue
		}
		for i, rawChl := range acc.RPCChannels {
			chl := maps.Clone(rawChl)
			chlName := utils.GetMapVal(chl, "name", "")
			if chlName == "" {
				return nil, errs.NewMsg(core.ErrBadConfig, "`name` is required in accounts.%s.rpc_channels[%d]", accName, i)
			}
			chl["_acc"] = accName
			if _, ok := chl["accounts"]; !ok {
				chl["accounts"] = []string{accName}
			}
			accChls = append(accChls, chl)
		}
	}
	items := maps.Clone(cfg.RPCChannels)
	for _, chl := range accChls {
		chlName := utils.PopMapVal(chl, "name", "")
		acc := utils.PopMapVal(chl, "_acc", "")
		base := items[chlName]
		if base == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "channel `%s.%s` not exists", acc, chlName)
		}
		chlCfg := maps.Clone(base)
		maps.Copy(chlCfg, chl)
		items[fmt.Sprintf("%s_%s", chlName, acc)] = chlCfg
	}
	built := make([]Channel, 0, len(items))
	for name, item := range items {
		channel, err := buildChannel(deps, name, item)
		if err != nil {
			closeChannels(built)
			return nil, errs.NewMsg(core.ErrBadConfig, "%v", err)
		}
		if channel.IsDisable() {
			continue
		}
		built = append(built, channel)
	}
	return built, nil
}

// closeChannels signals every channel to stop, then waits for all of them.
func closeChannels(channels []Channel) {
	stopped, done := context.WithCancel(context.Background())
	done()
	for _, channel := range channels {
		_ = channel.Close(stopped)
	}
	for _, channel := range channels {
		_ = channel.Close(context.Background())
	}
}
