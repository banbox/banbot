package strat

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

// DataRole identifies how an OnData event relates to the strategy job.
type DataRole uint8

const (
	// DataRoleMain is the job's primary K-line subscription.
	DataRoleMain DataRole = iota + 1
	// DataRoleInfo is an auxiliary K-line subscription.
	DataRoleInfo
	// DataRoleCustom is a non-K-line time-series subscription.
	DataRoleCustom
	// DataRoleDerived is an expression evaluated over aligned closed K-lines.
	DataRoleDerived
	// DataRoleTrades is a pushed batch of trades (WsSubs kind WsTrade).
	DataRoleTrades
	// DataRoleDepth is a pushed order book (WsSubs kind WsDepth).
	DataRoleDepth
	// DataRoleLive is a pushed, possibly unfinished K-line row (WsSubs kind WsKline).
	DataRoleLive
)

// DataEvent is the single payload of TradeStrat.OnData: K-lines (main and auxiliary timeframes), custom and
// derived series, pushed trades, order books and live K-lines. Role selects which fields are set.
// Bar-path events (main, info, custom, derived) belong to the job and are reused: they are valid only during the
// callback, copy what must outlive it. Pushed events (trades, depth, live) are separate values.
// DataFields is embedded so handlers can read the series fields of K-line, custom and derived events directly.
type DataEvent struct {
	*DataFields
	Role   DataRole
	Symbol *orm.Instrument
	// Env is the bar environment of a K-line event (main or auxiliary instrument and timeframe).
	Env *ta.BarEnv
	// Trades is set for DataRoleTrades.
	Trades []*banexg.Trade
	// Depth is set for DataRoleDepth.
	Depth *banexg.OrderBook
	// Row is the pushed row of DataRoleLive; View is its OHLCV projection.
	Row  *orm.DataSeries
	View *orm.SeriesOHLCV
}

// IsMain reports whether the event belongs to the job's primary subscription.
func (e *DataEvent) IsMain() bool {
	return e.Role == DataRoleMain
}

// IsKline reports whether the event is a primary or auxiliary K-line.
func (e *DataEvent) IsKline() bool {
	return e.Role == DataRoleMain || e.Role == DataRoleInfo
}

// IsPush reports whether the event is a websocket push (trades, order book or live K-line).
func (e *DataEvent) IsPush() bool {
	return e.Role >= DataRoleTrades
}

// LiveBar returns the pushed K-line of a DataRoleLive event as a banexg.Kline (nil for other roles).
func (e *DataEvent) LiveBar() *banexg.Kline {
	if e.Role != DataRoleLive || e.View == nil {
		return nil
	}
	return e.View.Bar()
}

// FnOnData handles one unified strategy data event.
type FnOnData func(s *StratJob, ev *DataEvent)

// DataHandlers routes each data role to an optional dedicated handler.
type DataHandlers struct {
	Main    FnOnData
	Info    FnOnData
	Custom  FnOnData
	Derived FnOnData
	Trades  FnOnData
	Depth   FnOnData
	Live    FnOnData
}

// RouteData builds an OnData callback that invokes at most one role handler.
func RouteData(handlers DataHandlers) FnOnData {
	return func(s *StratJob, ev *DataEvent) {
		var handler FnOnData
		switch ev.Role {
		case DataRoleMain:
			handler = handlers.Main
		case DataRoleInfo:
			handler = handlers.Info
		case DataRoleCustom:
			handler = handlers.Custom
		case DataRoleDerived:
			handler = handlers.Derived
		case DataRoleTrades:
			handler = handlers.Trades
		case DataRoleDepth:
			handler = handlers.Depth
		case DataRoleLive:
			handler = handlers.Live
		}
		if handler != nil {
			handler(s, ev)
		}
	}
}

// NeedsData reports whether the strategy has an OnData handler, so jobs must build DataFields for K-line and
// series events.
func (t *TradeStrat) NeedsData() bool { return t.OnData != nil }

// event resets the job's reusable event and returns it.
func (s *StratJob) event(role DataRole, fields *DataFields, ins *orm.Instrument, env *ta.BarEnv) *DataEvent {
	ev := &s.evt
	*ev = DataEvent{DataFields: fields, Role: role, Symbol: ins, Env: env}
	return ev
}

// DeliverMain delivers the closed main-timeframe bar: to OnBar when the strategy has one, else to OnData.
func (e JobEngine) DeliverMain(fields *DataFields) {
	s := e.job
	if h := s.funnelHost(); h != nil {
		h.CountFunnel(FunnelMainBar)
		if s.IsWarmUp() {
			h.CountFunnel(FunnelWarmBar)
		}
	}
	// Propose is accepted only while this callback runs
	p := s.prop
	if p != nil && !p.warm {
		p.phase = proposalInBar
		defer func() { p.phase = proposalClosed }()
	}
	if s.Strat.OnBar != nil {
		s.Strat.OnBar(s)
	} else if s.Strat.OnData != nil {
		s.Strat.OnData(s, s.event(DataRoleMain, fields, s.Ins, s.Env))
	}
}

// DeliverData delivers a data event of a role to OnData (K-line side inputs, custom and derived series) and
// reports whether the strategy handled it.
func (e JobEngine) DeliverData(role DataRole, fields *DataFields, ins *orm.Instrument, env *ta.BarEnv) bool {
	s := e.job
	if s.Strat.OnData == nil {
		return false
	}
	num1, num2 := GetJobInOutNum(s)
	s.countFunnel(FunnelDataEvent)
	s.Strat.OnData(s, s.event(role, fields, ins, env))
	CheckJobInOutNum(s, "OnData", num1, num2)
	return true
}
