package config

import (
	"strings"

	"github.com/banbox/banbot/pkg/textx"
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
			for _, channel := range account.RPCChannels {
				redactChannel(channel)
			}
		}
	}
	res.Venues = nil
	for _, market := range res.Markets {
		if market != nil {
			market.Options = nil
		}
	}
	if res.Database != nil {
		res.Database.Url, res.Database.SIDRegistryURL = "", ""
	}
	for name, channel := range res.RPCChannels {
		redactChannel(channel)
		res.RPCChannels[name] = channel
	}
	res.Mail = nil
	if res.SignalPush != nil {
		res.SignalPush.Secret, res.SignalPush.Addr = "", textx.MaskDBUrl(res.SignalPush.Addr)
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
			model.APIKey, model.BaseURL = "", textx.MaskDBUrl(model.BaseURL)
		}
	}
	return res
}

// PublicYAML is the configuration as an API response may show it: Desensitize, then RedactConfigText for what has
// no typed field to drop (producer args and other free-form maps, `user:password@` inside any value).
func (c *Config) PublicYAML() ([]byte, error) {
	data, err := c.Desensitize().DumpYaml()
	if err != nil {
		return nil, err
	}
	return []byte(RedactConfigText(string(data))), nil
}

// channelSecretKey reports whether a notification channel key holds a credential or a recipient: a key that names
// a secret, token, password or key, a URL or proxy (which may embed one), and the recipient ids.
func channelSecretKey(key string) bool {
	switch strings.ToLower(key) {
	case "corp_id", "chat_id", "agent_id", "url", "proxy", "touser", "webhook", "key":
		return true
	}
	return secretKeyName(key)
}

// redactChannel drops the credential and recipient keys of one notification channel (see channelSecretKey).
func redactChannel(channel map[string]interface{}) {
	for key := range channel {
		if channelSecretKey(key) {
			delete(channel, key)
		}
	}
}
