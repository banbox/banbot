package config

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/colls"
)

// Configurations are copied by one reflection walk over the exported fields, so a field added to a struct is
// copied without touching this file. The only unexported state a configuration carries is the hyperparameter
// definition cache of a policy (RunPolicyConfig.defs) and the shared, immutable env scrubber (Config.scrub),
// which are copied explicitly.

// Clone returns a deep copy that shares no map, slice or pointer with c.
func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	res := cloneConfigValue(c).(*Config)
	res.scrub = c.scrub
	for i, policy := range res.Policies {
		if policy != nil && c.Policies[i] != nil {
			policy.defs = cloneParamDefs(c.Policies[i].defs)
		}
	}
	return res
}

// CloneForRun is the copy a child runtime of a process starts from: Clone without the sections that bind a
// process-wide service (api_server, rpc_channels, mail). Per-account runtime configs opt back into the
// notification sections with CopyNotifications.
func (c *Config) CloneForRun() *Config {
	res := c.Clone()
	if res != nil {
		res.APIServer, res.RPCChannels, res.Mail = nil, nil, nil
	}
	return res
}

// Clone returns an independent copy of the policy, including its hyperparameter definitions.
func (c *RunPolicyConfig) Clone() *RunPolicyConfig {
	if c == nil {
		return nil
	}
	res := cloneConfigValue(c).(*RunPolicyConfig)
	res.defs = cloneParamDefs(c.defs)
	return res
}

func cloneParamDefs(src map[string]*core.Param) map[string]*core.Param {
	if src == nil {
		return nil
	}
	res := make(map[string]*core.Param, len(src))
	for name, def := range src {
		if def != nil {
			item := *def
			res[name] = &item
		}
	}
	return res
}

func cloneStringMap(src map[string]interface{}) map[string]interface{} {
	if src == nil {
		return nil
	}
	res := make(map[string]interface{}, len(src))
	for key, val := range src {
		res[key] = cloneConfigValue(val)
	}
	return res
}

func cloneConfigValue(val interface{}) interface{} { return colls.DeepCopy(val) }

func (tr *TimeTuple) Clone() *TimeTuple {
	if tr == nil {
		return nil
	}
	res := *tr
	return &res
}

// Clone returns a copy; a nil receiver gives nil.
func (c *OrderGuardConfig) Clone() *OrderGuardConfig {
	if c == nil {
		return nil
	}
	return cloneConfigValue(c).(*OrderGuardConfig)
}

// Clone returns a deep copy; a nil receiver gives nil.
func (c *EntryGateConfig) Clone() *EntryGateConfig {
	if c == nil {
		return nil
	}
	return cloneConfigValue(c).(*EntryGateConfig)
}

// Clone returns a deep copy; a nil receiver gives nil.
func (c *SignalPushConfig) Clone() *SignalPushConfig {
	if c == nil {
		return nil
	}
	return cloneConfigValue(c).(*SignalPushConfig)
}

// Clone returns an independent copy of the account configuration.
func (a *AccountConfig) Clone() *AccountConfig {
	if a == nil {
		return nil
	}
	return cloneConfigValue(a).(*AccountConfig)
}
