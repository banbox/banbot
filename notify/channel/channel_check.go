package channel

import (
	"fmt"
	"maps"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/utils"
)

// CheckChannels is the static check of the notification channels a live run builds (buildChannels): every
// `rpc_channels` item names a registered type, and every account override names a configured channel. It calls
// no factory, so nothing is connected and nothing is started.
func CheckChannels(cfg *config.Config) []config.Issue {
	if cfg == nil {
		return nil
	}
	var issues []config.Issue
	for _, name := range slices.Sorted(maps.Keys(cfg.RPCChannels)) {
		chlType := utils.GetMapVal(cfg.RPCChannels[name], "type", "")
		if _, ok := channelFactories.Lookup(chlType); !ok {
			issues = append(issues, *config.NewIssue(config.CodeRPCChannelTypeUnknown, "rpc_channels."+name+".type", "RPCChannel not support: the type is not registered"))
		}
	}
	for _, account := range slices.Sorted(maps.Keys(cfg.Accounts)) {
		acc := cfg.Accounts[account]
		if acc == nil || acc.NoTrade {
			continue
		}
		for i, item := range acc.RPCChannels {
			field := fmt.Sprintf("accounts.%s.rpc_channels[%d]", account, i)
			switch name := utils.GetMapVal(item, "name", ""); {
			case name == "":
				issues = append(issues, *config.NewIssue(config.CodeRPCChannelNameMissing, field+".name", "`name` is required in %s", field))
			case cfg.RPCChannels[name] == nil:
				issues = append(issues, *config.NewIssue(config.CodeRPCChannelUnknown, field+".name", "channel `%s.%s` not exists", account, name))
			}
		}
	}
	return issues
}
