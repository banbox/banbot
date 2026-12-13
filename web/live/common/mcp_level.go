package common

import (
	"github.com/banbox/banbot/web/mcp"
)

func LiveMCPLevel(value string) mcp.Level {
	switch value {
	case "operate":
		return mcp.Operate
	case "trade":
		return mcp.Trade
	default:
		return mcp.Read
	}
}
