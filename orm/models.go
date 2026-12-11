package orm

import "time"

// AdjFactor is one stored point of an instrument's adjustment line (adj_factors / adj_factors_q): the state from
// StartMs until the next point. See AdjPoint for the meaning of the factors.
type AdjFactor struct {
	Sid     int32   `json:"sid"`
	SubID   int32   `json:"sub_id"`   // contract a continuous series trades from StartMs, 0 for ordinary instruments
	StartMs int64   `json:"start_ms"` // ex time or roll time, UTC ms
	Factor  float64 `json:"factor"`   // cumulative backward price factor
	Share   float64 `json:"share"`    // cumulative share factor, 1 when unknown
}

type InsKline struct {
	Sid       int32     `json:"sid"`
	Timeframe string    `json:"timeframe"`
	Ts        time.Time `json:"ts"`
	StartMs   int64     `json:"start_ms"`
	StopMs    int64     `json:"stop_ms"`
}

type SRange struct {
	Sid       int32  `json:"sid"`
	Table     string `json:"table"`
	Timeframe string `json:"timeframe"`
	StartMs   int64  `json:"start_ms"`
	StopMs    int64  `json:"stop_ms"`
	HasData   bool   `json:"has_data"`
}

type SeriesRangeSummary struct {
	Sid       int32       `json:"sid"`
	Table     string      `json:"table"`
	Source    string      `json:"source"`
	Timeframe string      `json:"timeframe"`
	StartMs   int64       `json:"start_ms"`
	StopMs    int64       `json:"stop_ms"`
	HasData   bool        `json:"has_data"`
	Segments  int64       `json:"segments"`
	Symbol    *Instrument `json:"symbol,omitempty"`
}

type KlineUn struct {
	Sid       int32   `json:"sid"`
	StartMs   int64   `json:"start_ms"`
	StopMs    int64   `json:"stop_ms"`
	ExpireMs  int64   `json:"expire_ms"`
	Timeframe string  `json:"timeframe"`
	Open      float64 `json:"open"`
	High      float64 `json:"high"`
	Low       float64 `json:"low"`
	Close     float64 `json:"close"`
	Volume    float64 `json:"volume"`
	Quote     float64 `json:"quote"`
	BuyVolume float64 `json:"buy_volume"`
	TradeNum  int64   `json:"trade_num"`
}
