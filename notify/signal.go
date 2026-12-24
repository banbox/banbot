package notify

// SignalVersion is the signal_version of the current SignalOrderMsg shape. Version 1 (no signal_version field)
// carried only the fields up to traded_at; version 2 appended the instrument identity fields; version 3 appended
// the engine's leg intent (is_exit, position_side); version 4 added no field: it states the unit of the quantities,
// multiplier being what one unit of amount/filled is worth (value = quantity x multiplier x price, quantity x
// multiplier / price when inverse), 1 for linear crypto contracts whatever their venue contract size.
const SignalVersion = 4

// SignalOrderMsg mirrors bansite biz.SignalOrderMsg (JSON field names are the protocol). Fields are only ever
// appended; the first block (secret .. traded_at) is the frozen version 1 shape.
//
// symbol is the instrument's canonical symbol (orm.Instrument.Symbol, e.g. "BTC/USDT:USDT" or "600000.SH"): it is
// unique only inside one scope, so with several markets the same symbol can name different instruments. The
// receiver must identify an instrument by sid (stable across the runtime catalog) or by (scope, symbol), never by
// symbol alone; market is the runtime market label that served it.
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

	// Appended in signal_version 2. Instrument fields are empty/zero when the catalog does not know the sid.
	Sid           int64   `json:"sid"`            // stable instrument id, always set
	Market        string  `json:"market"`         // runtime market label serving the instrument; "" when none
	Venue         string  `json:"venue"`          // trading venue id of that market ("" without a broker)
	Asset         string  `json:"asset"`          // crypto / stock / etf / index / future / forex / cfd / bond
	Kind          string  `json:"kind"`           // spot / perp / future / option
	Scope         string  `json:"scope"`          // listing MIC or venue id; identity is (scope, symbol)
	Base          string  `json:"base"`           // base currency
	Quote         string  `json:"quote"`          // quote currency
	Multiplier    float64 `json:"multiplier"`     // worth of one amount unit (version 4)
	SignalVersion int32   `json:"signal_version"` // notify.SignalVersion

	// Appended in signal_version 3: the engine's own role of the leg (see ormo.LegIntent). An older sender omits
	// them, a receiver then falls back to entry_local_id != "" for is_exit.
	IsExit       bool   `json:"is_exit"`       // the leg closes or reduces the position; false for the entry leg
	PositionSide string `json:"position_side"` // long or short: the side of the position the leg belongs to
}
