package orm

import (
	"github.com/banbox/banexg"
)

type KlineAgg struct {
	TimeFrame string
	MSecs     int64
	AggFrom   string
	AggStart  string
	AggEnd    string
	AggEvery  string
	CpsBefore string
	Retention string
}

// AdjInfo is one segment of an instrument's adjustment history (see FactorLine): the span between two
// consecutive factor changes.
type AdjInfo struct {
	// Instrument is the contract a continuous series trades during the segment; nil for ordinary instruments.
	*Instrument
	Factor    float64 // cumulative backward price factor of the segment 累计后复权因子
	Share     float64 // cumulative share factor of the segment (splits, bonus issues) 累计股本因子
	CumFactor float64 // applied price ratio: adjusted price = raw price * CumFactor 已应用的价格比例
	VolFactor float64 // applied volume ratio: adjusted volume = raw volume * VolFactor 已应用的成交量比例
	StartMS   int64   // start timestamp 开始时间
	StopMS    int64   // stop timestamp, 0 = open 结束时间
}

type InfoKline struct {
	*banexg.PairTFKline
	Sid      int32
	Adj      *AdjInfo
	IsWarmUp bool
}

type SeriesOHLCV struct {
	Sid       int32
	Ins       *Instrument
	Source    string
	Time      int64
	EndMS     int64
	TimeFrame string
	Open      float64
	High      float64
	Low       float64
	Close     float64
	Volume    float64
	Quote     float64
	BuyVolume float64
	TradeNum  int64
	Adj       *AdjInfo
	IsWarmUp  bool
	Closed    bool
}

func (s *SeriesOHLCV) Symbol() string {
	if s == nil || s.Ins == nil {
		return ""
	}
	return s.Ins.Symbol
}

func (s *SeriesOHLCV) Bar() *banexg.Kline {
	if s == nil {
		return nil
	}
	return &banexg.Kline{
		Time:      s.Time,
		Open:      s.Open,
		High:      s.High,
		Low:       s.Low,
		Close:     s.Close,
		Volume:    s.Volume,
		Quote:     s.Quote,
		BuyVolume: s.BuyVolume,
		TradeNum:  s.TradeNum,
	}
}

func (s *SeriesOHLCV) ToInfoKline() *InfoKline {
	if s == nil || s.Ins == nil {
		return nil
	}
	bar := s.Bar()
	if bar == nil {
		return nil
	}
	return &InfoKline{
		PairTFKline: &banexg.PairTFKline{
			Symbol:    s.Ins.Symbol,
			TimeFrame: s.TimeFrame,
			Kline:     *bar,
		},
		Sid:      s.Sid,
		Adj:      s.Adj,
		IsWarmUp: s.IsWarmUp,
	}
}

// AdjFactorOptions are the inputs of an adjustment-factor calculation: OutPath is the output directory.
type AdjFactorOptions struct {
	OutPath string
}
