package orm

// RollBar is one trading day of one contract; DayMS is the trading-day start (the 1d bar ts).
type RollBar struct {
	DayMS             int64
	Close, Volume, OI float64
}
