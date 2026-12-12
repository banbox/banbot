package notify

// SignalOrderMsg mirrors bansite biz.SignalOrderMsg (JSON field names are the protocol).
type SignalOrderMsg struct {
	Secret       string  `json:"secret"`
	LocalID      string  `json:"local_id"`
	OrderID      string  `json:"order_id"`
	EntryLocalID string  `json:"entry_local_id"`
	Symbol       string  `json:"symbol"`
	Timeframe    string  `json:"timeframe"`
	Side         string  `json:"side"`
	IsShort      bool    `json:"is_short"`
	Leverage     float64 `json:"leverage"`
	MarginMode   string  `json:"margin_mode"` // "", cross or isolated; empty = unknown, followers must not set it
	Strategy     string  `json:"strategy"`
	Tag          string  `json:"tag"`
	MaxDelaySecs int32   `json:"max_delay_secs"`
	Price        float64 `json:"price"`
	Amount       float64 `json:"amount"`
	Filled       float64 `json:"filled"`
	Average      float64 `json:"average"`
	Cost         float64 `json:"cost"`
	Fee          float64 `json:"fee"`
	FeeAsset     string  `json:"fee_asset"`
	Status       int32   `json:"status"`
	TradedAt     int64   `json:"traded_at"`
}
