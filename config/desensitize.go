package config

import (
	"bytes"
	"errors"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banexg/errs"
	"gopkg.in/yaml.v3"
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

// SnapshotYAML is the configuration a result directory keeps: Desensitize, then every other value the redaction
// rules (RedactConfigText) treat as a credential is removed, such as a producer's api_key or a password inside a
// connection string. Keys are removed rather than masked, so that replaying the file takes them from the local
// configuration again instead of overriding it with a placeholder.
func (c *Config) SnapshotYAML() ([]byte, *errs.Error) {
	data, err := c.Desensitize().DumpYaml()
	if err != nil {
		return nil, err
	}
	redacted := RedactConfigText(string(data))
	if !strings.Contains(redacted, redactedValue) {
		return data, nil
	}
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(redacted), &doc); err != nil {
		return nil, errs.New(core.ErrMarshalFail, err)
	}
	dropRedacted(&doc)
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := errors.Join(enc.Encode(&doc), enc.Close()); err != nil {
		return nil, errs.New(core.ErrMarshalFail, err)
	}
	return out.Bytes(), nil
}

// dropRedacted removes the mapping entries and list items whose value holds a redaction marker.
func dropRedacted(n *yaml.Node) {
	marked := func(v *yaml.Node) bool { return v.Kind == yaml.ScalarNode && strings.Contains(v.Value, redactedValue) }
	kept := n.Content[:0]
	switch n.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			if !marked(n.Content[i+1]) {
				dropRedacted(n.Content[i+1])
				kept = append(kept, n.Content[i], n.Content[i+1])
			}
		}
	default:
		for _, child := range n.Content {
			if !marked(child) {
				dropRedacted(child)
				kept = append(kept, child)
			}
		}
	}
	n.Content = kept
}

// channelSecretKey reports whether a notification channel key holds a credential or a recipient: a key that names
// a secret, token, password or key, a URL or proxy (which may embed one), and the recipient ids.
func channelSecretKey(key string) bool {
	switch strings.ToLower(key) {
	case "corp_id", "chat_id", "agent_id", "url", "proxy", "touser", "webhook", "key":
		return true
	}
	return SecretKey(key)
}

// redactChannel drops the credential and recipient keys of one notification channel (see channelSecretKey).
func redactChannel(channel map[string]interface{}) {
	for key := range channel {
		if channelSecretKey(key) {
			delete(channel, key)
		}
	}
}
