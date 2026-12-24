package config

import (
	"fmt"
	"math"
	"time"
)

// LLMModelConfig represents a single LLM model configuration.
type LLMModelConfig struct {
	Name                     string                 `yaml:"name,omitempty" mapstructure:"name" doc:"Model id sent to the provider (e.g. gpt-4); the map key is only the local entry name." doc_zh:"发给提供方的模型 id（如 gpt-4）；映射键只是本地条目名"`
	Extend                   interface{}            `yaml:"extend,omitempty" mapstructure:"extend" doc:"Entry name or list of entry names to inherit from; non-zero fields of this entry override the parents, payload maps are merged." doc_zh:"继承的条目名或条目名列表；本条目的非零字段覆盖父条目，payload 按键合并"` // string or []string
	APIType                  string                 `yaml:"api_type,omitempty" mapstructure:"api_type" doc:"openai (default, any OpenAI-compatible endpoint), glm-plan (GLM coding plan client) or anthropic (native Claude Messages API; structured calls only, not the Web assistant)." doc_zh:"openai（默认，任意 OpenAI 兼容端点）、glm-plan（GLM 编码套餐客户端）或 anthropic（Claude 原生 Messages API；仅结构化调用，不支持 Web 助手）"`
	APIKey                   string                 `yaml:"api_key,omitempty" mapstructure:"api_key" doc:"API key of the provider; ${ENV} references are expanded." doc_zh:"提供方 API key；支持 ${ENV} 环境变量引用"`
	BaseURL                  string                 `yaml:"base_url,omitempty" mapstructure:"base_url" doc:"Base URL of the provider API (e.g. https://api.openai.com/v1)." doc_zh:"提供方 API 基础地址（如 https://api.openai.com/v1）"`
	Timeout                  int                    `yaml:"timeout,omitempty" mapstructure:"timeout" doc:"Request timeout in seconds. The Web assistant can only shorten its built-in 90 s; structured calls use the value as is, 0 = 90 s." doc_zh:"请求超时（秒）。Web 助手只能缩短内置的 90 秒；结构化调用按该值执行，0 为 90 秒"`
	Temperature              *float64               `yaml:"temperature,omitempty" mapstructure:"temperature" doc:"Sampling temperature sent to the model; unset = provider default." doc_zh:"发给模型的采样温度；不设置=提供方默认值"`
	Concurrency              int                    `yaml:"concurrency,omitempty" mapstructure:"concurrency" doc:"Web assistant concurrent request limit; it can only lower the built-in 4, 0 keeps 4." doc_zh:"Web 助手并发请求上限；只能调低内置的 4，0 保持 4"`
	Payload                  map[string]interface{} `yaml:"payload,omitempty" mapstructure:"payload" doc:"Extra fields merged into every request body (OpenAI extra fields, or the GLM payload)." doc_zh:"合并进每个请求体的额外字段（OpenAI 的 extra fields，或 GLM 的 payload）"`
	PriceIn                  *float64               `yaml:"price_in,omitempty" mapstructure:"price_in" doc:"USD per million input tokens; used to estimate call cost. Cost is unknown unless price_in and price_out are both set." doc_zh:"每百万输入 token 的美元单价，用于估算调用费用；price_in 与 price_out 都设置才能算出费用"`
	PriceOut                 *float64               `yaml:"price_out,omitempty" mapstructure:"price_out" doc:"USD per million output tokens." doc_zh:"每百万输出 token 的美元单价"`
	PriceCacheRead           *float64               `yaml:"price_cache_read,omitempty" mapstructure:"price_cache_read" doc:"USD per million cached input tokens; unset = price_in." doc_zh:"每百万缓存命中输入 token 的美元单价；不设置=price_in"`
	KnowledgeCutoff          string                 `yaml:"knowledge_cutoff,omitempty" mapstructure:"knowledge_cutoff" doc:"Training data cutoff of the model, YYYY-MM-DD." doc_zh:"模型训练数据截止日期，YYYY-MM-DD"`
	AgentShareTradingData    bool                   `yaml:"agent_share_trading_data,omitempty" mapstructure:"agent_share_trading_data" doc:"true lets the browser assistant send order/balance/position tool results to the model; default false keeps them local. Not inherited via extend." doc_zh:"true 时浏览器助手可把订单/余额/持仓等工具结果发给模型；默认 false 仅本地显示。不经 extend 继承"`
	AgentShareStrategySource bool                   `yaml:"agent_share_strategy_source,omitempty" mapstructure:"agent_share_strategy_source" doc:"true lets the browser assistant send strategy source code read by its tools to the model; default false keeps it local. Independent of agent_share_trading_data and not inherited via extend." doc_zh:"true 时浏览器助手可把工具读取的策略源码发给模型；默认 false 仅本地显示。独立于 agent_share_trading_data，不经 extend 继承"`
}

// ResolveLLMModels resolves the 'extend' field in LLM model configurations.
func ResolveLLMModels(models map[string]*LLMModelConfig) error {
	if models == nil {
		return nil
	}
	resolved := make(map[string]bool)
	for name := range models {
		if err := resolveModel(models, name, resolved, []string{}); err != nil {
			return err
		}
	}
	for name, m := range models {
		if err := m.validate(); err != nil {
			return fmt.Errorf("llm_models.%s: %w", name, err)
		}
	}
	return nil
}

func (m *LLMModelConfig) validate() error {
	for key, price := range map[string]*float64{"price_in": m.PriceIn, "price_out": m.PriceOut, "price_cache_read": m.PriceCacheRead} {
		if price != nil && !(*price >= 0 && *price <= math.MaxFloat64) {
			return fmt.Errorf("%s must be a finite number >= 0", key)
		}
	}
	if m.KnowledgeCutoff != "" {
		if _, err := time.Parse(time.DateOnly, m.KnowledgeCutoff); err != nil {
			return fmt.Errorf("knowledge_cutoff must be YYYY-MM-DD")
		}
	}
	return nil
}

// SubstituteEnvValue applies SubstituteEnvVars recursively to a value tree.
func SubstituteEnvValue(val interface{}, policy EnvPolicy) interface{} {
	switch v := val.(type) {
	case string:
		return SubstituteEnvVars(v, policy)
	case map[string]interface{}:
		for k, vv := range v {
			v[k] = SubstituteEnvValue(vv, policy)
		}
		return v
	case map[interface{}]interface{}:
		for k, vv := range v {
			v[k] = SubstituteEnvValue(vv, policy)
		}
		return v
	case []interface{}:
		for i, vv := range v {
			v[i] = SubstituteEnvValue(vv, policy)
		}
		return v
	case []string:
		for i, vv := range v {
			v[i] = SubstituteEnvVars(vv, policy)
		}
		return v
	default:
		return val
	}
}

func resolveModel(models map[string]*LLMModelConfig, name string, resolved map[string]bool, chain []string) error {
	if resolved[name] {
		return nil
	}
	for _, c := range chain {
		if c == name {
			return fmt.Errorf("circular dependency detected in model inheritance: %v", append(chain, name))
		}
	}
	model := models[name]
	if model == nil {
		return fmt.Errorf("model '%s' not found", name)
	}
	if model.Extend == nil {
		resolved[name] = true
		return nil
	}

	var parentNames []string
	switch v := model.Extend.(type) {
	case string:
		parentNames = []string{v}
	case []interface{}:
		for _, p := range v {
			if s, ok := p.(string); ok {
				parentNames = append(parentNames, s)
			}
		}
	case []string:
		parentNames = v
	default:
		return fmt.Errorf("invalid extend type for model '%s'", name)
	}

	newChain := append(chain, name)
	for _, parentName := range parentNames {
		if err := resolveModel(models, parentName, resolved, newChain); err != nil {
			return err
		}
	}

	merged := &LLMModelConfig{}
	for _, parentName := range parentNames {
		parent := models[parentName]
		if parent == nil {
			return fmt.Errorf("parent model '%s' not found for model '%s'", parentName, name)
		}
		mergeModelConfig(merged, parent)
	}
	mergeModelConfig(merged, model)
	// Sharing private data requires an explicit opt-in on the selected model.
	merged.AgentShareTradingData = model.AgentShareTradingData
	merged.AgentShareStrategySource = model.AgentShareStrategySource

	models[name] = merged
	resolved[name] = true
	return nil
}

// mergeModelConfig merges source into target (non-zero values from source override target).
func mergeModelConfig(target, source *LLMModelConfig) {
	if source.Name != "" {
		target.Name = source.Name
	}
	if source.APIType != "" {
		target.APIType = source.APIType
	}
	if source.APIKey != "" {
		target.APIKey = source.APIKey
	}
	if source.BaseURL != "" {
		target.BaseURL = source.BaseURL
	}
	if source.Timeout != 0 {
		target.Timeout = source.Timeout
	}
	if source.Temperature != nil {
		target.Temperature = source.Temperature
	}
	if source.Concurrency != 0 {
		target.Concurrency = source.Concurrency
	}
	if source.PriceIn != nil {
		target.PriceIn = source.PriceIn
	}
	if source.PriceOut != nil {
		target.PriceOut = source.PriceOut
	}
	if source.PriceCacheRead != nil {
		target.PriceCacheRead = source.PriceCacheRead
	}
	if source.KnowledgeCutoff != "" {
		target.KnowledgeCutoff = source.KnowledgeCutoff
	}
	if source.Payload != nil {
		if target.Payload == nil {
			target.Payload = make(map[string]interface{})
		}
		for k, v := range source.Payload {
			target.Payload[k] = v
		}
	}
}
