package agent

import (
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	agentmodel "github.com/banbox/banbot/llm"
	"github.com/banbox/banexg/log"
	"github.com/cloudwego/eino/components/model"
	"go.uber.org/zap"
)

// Why an llm_models entry cannot serve the assistant.
const (
	reasonInvalidEntry = "invalid_entry"
	// reasonAnthropic: the native Claude client only answers one-off structured calls.
	reasonAnthropic = "anthropic_chat_unsupported"
	reasonNoKey     = "api_key_missing"
)

const (
	policyTrading = 1 << iota
	policySource
)

// policy is what private data a model entry may be sent. Both default to false.
type policy struct{ trading, source bool }

func (p policy) bits() int {
	bits := 0
	if p.trading {
		bits |= policyTrading
	}
	if p.source {
		bits |= policySource
	}
	return bits
}

// covers reports whether p shares at least everything the recorded bits did.
func (p policy) covers(bits int) bool { return bits&^p.bits() == 0 }

// modelInfo describes an entry to the browser.
type modelInfo struct {
	Name           string `json:"name"`
	Model          string `json:"model,omitempty"`
	Available      bool   `json:"available"`
	Reason         string `json:"reason,omitempty"`
	ShareTrading   bool   `json:"share_trading_data"`
	ShareStrategy  bool   `json:"share_strategy_source"`
	DefaultedEntry bool   `json:"default,omitempty"`
}

type modelEntry struct {
	name    string
	factory func() (model.ToolCallingChatModel, error)
	probe   func() (model.ToolCallingChatModel, error)
	slots   chan struct{}
	timeout time.Duration // bounds one model call, and one request without a session
	policy  policy
	// secret is the entry's key, only to keep it out of the log.
	secret string
}

func (s *Server) policy() policy {
	return policy{trading: s.shareTradingData, source: s.shareStrategySource}
}

// loadModels reads every llm_models entry. The first usable one in key order is the default.
func (s *Server) loadModels(cfg interface {
	agentmodel.ModelConfigProvider
	agentmodel.ModelNamesProvider
}) {
	s.others = map[string]*modelEntry{}
	for _, name := range cfg.GetLLMModelNames() {
		item, err := cfg.GetLLMModel(name)
		if err != nil || item == nil {
			s.models = append(s.models, modelInfo{Name: name, Reason: reasonInvalidEntry})
			continue
		}
		info := modelInfo{Name: name, Model: item.Name, ShareTrading: item.AgentShareTradingData,
			ShareStrategy: item.AgentShareStrategySource}
		if item.APIType == "anthropic" {
			info.Reason = reasonAnthropic
			s.models = append(s.models, info)
			continue
		}
		if agentmodel.MissingAPIKey(item) {
			info.Reason = reasonNoKey
			log.Warn("assistant model has no API key; set llm_models.<name>.api_key or the variable it references",
				zap.String("model", name))
			s.models = append(s.models, info)
			continue
		}
		info.Available = true
		entry := s.newEntry(name, item)
		if s.defaultName == "" {
			info.DefaultedEntry = true
			s.defaultName = name
			s.factory, s.probeFactory, s.slots, s.timeout = entry.factory, entry.probe, entry.slots, entry.timeout
			s.secret = entry.secret
			s.shareTradingData, s.shareStrategySource = entry.policy.trading, entry.policy.source
		} else {
			s.others[name] = entry
		}
		s.models = append(s.models, info)
	}
}

func (s *Server) newEntry(name string, item *config.LLMModelConfig) *modelEntry {
	e := &modelEntry{name: name, secret: item.APIKey, timeout: defaultTimeout, slots: make(chan struct{}, maxSlots),
		policy: policy{trading: item.AgentShareTradingData, source: item.AgentShareStrategySource}}
	if item.Concurrency > 0 && item.Concurrency < maxSlots {
		e.slots = make(chan struct{}, item.Concurrency)
	}
	if item.Timeout > 0 && item.Timeout < int(defaultTimeout/time.Second) {
		e.timeout = time.Duration(item.Timeout) * time.Second
	}
	e.factory = sync.OnceValues(func() (model.ToolCallingChatModel, error) {
		return agentmodel.NewToolCallingChatModel(item)
	})
	e.probe = e.factory
	if len(item.Payload) > 0 {
		// Provider overrides can replace messages or add tools.
		probeConfig := *item
		probeConfig.Payload = nil
		e.probe = sync.OnceValues(func() (model.ToolCallingChatModel, error) {
			return agentmodel.NewToolCallingChatModel(&probeConfig)
		})
	}
	return e
}

// pick returns the entry named by name, or the default one for "". code explains why there is none.
func (s *Server) pick(name string) (*modelEntry, string) {
	if name != "" && name != s.defaultName {
		if e := s.others[name]; e != nil {
			return e, ""
		}
		for _, m := range s.models {
			if m.Name == name && !m.Available {
				if m.Reason == reasonNoKey {
					return nil, "model_key_missing"
				}
				return nil, "model_unsupported"
			}
		}
		return nil, "model_unknown"
	}
	if s.factory == nil {
		return nil, s.unconfigured()
	}
	return &modelEntry{name: s.defaultName, factory: s.factory, slots: s.slots, timeout: s.timeout, policy: s.policy(),
		secret: s.secret}, ""
}

// unconfigured distinguishes no model from models the assistant cannot use.
func (s *Server) unconfigured() string {
	for _, m := range s.models {
		if m.Reason == reasonNoKey {
			return "model_key_missing"
		}
	}
	if len(s.models) > 0 {
		return "model_unsupported"
	}
	return "model_unconfigured"
}
