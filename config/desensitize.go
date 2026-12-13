package config

import (
	"strings"

	"github.com/banbox/banexg/utils"
)

/*
Desensitize
屏蔽配置对象中的敏感信息
database.url
accounts.*.(prod|test) (the whole credential block: api_key, api_secret, password, uid, token, extra)
venues.*, markets.*.options (may carry tokens)
rpc_channels.*.*secret
signal_push.secret
api_server.jwt_secret_key
api_server.users[*].{pwd,pwd_hash}
llm_models.*.api_key
*/
func (c *Config) Desensitize() *Config {
	res := c.Clone()
	for _, account := range res.Accounts {
		if account != nil {
			account.Prod, account.Test = nil, nil
			account.APIServer = nil
		}
	}
	res.Venues = nil
	for _, market := range res.Markets {
		if market != nil {
			market.Options = nil
		}
	}
	if res.Database != nil {
		res.Database.Url = ""
	}
	for name, channel := range res.RPCChannels {
		chlType := utils.GetMapVal(channel, "type", "")
		for key := range channel {
			if strings.Contains(strings.ToLower(key), "secret") {
				delete(channel, key)
			}
		}
		if chlType == "wework" {
			delete(channel, "corp_id")
		} else if chlType == "telegram" {
			delete(channel, "token")
			delete(channel, "chat_id")
		}
		res.RPCChannels[name] = channel
	}
	res.Mail = nil
	if res.SignalPush != nil {
		res.SignalPush.Secret = ""
	}
	if api := res.APIServer; api != nil {
		api.JWTSecretKey = ""
		api.Turnstile.SecretKey = ""
		api.MCP.GatewayRead = nil
		api.MCP.GatewayLink = nil
		for _, user := range api.Users {
			if user != nil {
				user.Password, user.PasswordHash = "", ""
			}
		}
	}
	for _, model := range res.LLMModels {
		if model != nil {
			model.APIKey = ""
		}
	}
	return res
}
