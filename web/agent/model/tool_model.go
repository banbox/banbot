package model

import (
	"github.com/banbox/banbot/config"
	"github.com/cloudwego/eino/components/model"
)

// NewToolCallingChatModel creates a model for a caller that owns its runtime
// configuration and concurrency limits.
func NewToolCallingChatModel(cfg *config.LLMModelConfig) (model.ToolCallingChatModel, error) {
	return createChatModelFromConfig(cfg)
}
