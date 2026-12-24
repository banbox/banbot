package llm

import "github.com/banbox/banbot/config"

// CostUSD estimates the price of one reply from the entry's per-million-token prices. known is false when the
// entry lacks price_in or price_out, or the provider reported no usage.
func CostUSD(cfg *config.LLMModelConfig, r StructuredReply) (usd float64, known bool) {
	if cfg == nil || cfg.PriceIn == nil || cfg.PriceOut == nil || !r.UsageKnown {
		return 0, false
	}
	cachePrice := *cfg.PriceIn
	if cfg.PriceCacheRead != nil {
		cachePrice = *cfg.PriceCacheRead
	}
	cached := min(max(r.CacheReadTokens, 0), r.InTokens)
	return (float64(r.InTokens-cached)**cfg.PriceIn + float64(cached)*cachePrice + float64(r.OutTokens)**cfg.PriceOut) / 1e6, true
}
