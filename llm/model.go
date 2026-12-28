// Package llm builds chat models and runs structured (JSON Schema) calls from llm_models entries.
package llm

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strings"

	"github.com/banbox/banbot/config"
	openaicomp "github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/components/model"
)

// ModelConfigProvider provides access to model configuration by name.
type ModelConfigProvider interface {
	GetLLMModel(name string) (*config.LLMModelConfig, error)
}

// ModelNamesProvider provides a default ordered model list.
type ModelNamesProvider interface {
	GetLLMModelNames() []string
}

func createChatModelFromConfig(cfg *config.LLMModelConfig) (model.ToolCallingChatModel, error) {
	if cfg.APIType == apiAnthropic {
		return nil, fmt.Errorf("api_type %q does not support chat models (assistant, inspect summary) yet; use an openai or glm-plan entry for them", apiAnthropic)
	}
	if cfg.APIType == apiGLMPlan {
		glm := NewGLMChatModel(cfg.APIKey, cfg.BaseURL, cfg.Name)
		if len(cfg.Payload) > 0 {
			glm.payload = cfg.Payload
		}
		return glm, nil
	}

	chatConfig := &openaicomp.ChatModelConfig{
		Model:       cfg.Name,
		APIKey:      cfg.APIKey,
		BaseURL:     cfg.BaseURL,
		ExtraFields: cfg.Payload,
	}
	if cfg.Temperature != nil {
		temp := float32(*cfg.Temperature)
		chatConfig.Temperature = &temp
	}

	chatModel, err := openaicomp.NewChatModel(context.Background(), chatConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create OpenAI chat model: %w", err)
	}
	return chatModel, nil
}

// MissingAPIKey reports an entry that cannot authenticate: it has no key and its endpoint is not a local one,
// which may need none. An api_key written as an unset environment variable counts as absent.
func MissingAPIKey(cfg *config.LLMModelConfig) bool {
	switch cfg.APIType {
	case apiGLMPlan:
		return NewGLMChatModel(cfg.APIKey, cfg.BaseURL, cfg.Name).apiKey == ""
	case apiAnthropic:
		return false
	}
	return cfg.APIKey == "" && !localEndpoint(cfg.BaseURL)
}

// localEndpoint reports a base URL on this machine or a private network: an address, localhost, a .local or
// .internal name, or a single-label host such as a container's service name.
func localEndpoint(base string) bool {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback() || ip.IsPrivate() || ip.IsUnspecified()
	}
	return !strings.Contains(host, ".") || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") ||
		strings.HasSuffix(host, ".localhost")
}
