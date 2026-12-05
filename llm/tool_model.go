package llm

import "github.com/cloudwego/eino/components/model"

// NewToolCallingChatModel creates a model for a caller that owns its runtime
// configuration and concurrency limits.
func NewToolCallingChatModel(cfg *LLMModelConfig) (model.ToolCallingChatModel, error) {
	return createChatModelFromConfig(cfg)
}
