// Package rolls is the continuous-contract roll state machine: RollBook drives one RollLeg per (account, strategy,
// signal sid, old to new contract) through close, open and done/failed, over an executor (RollExec) and a store
// supplied by the order manager (the backtest executor lives with SimBroker in biz/orders, LiveRoll here).
package rolls
