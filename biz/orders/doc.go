// Package orders holds the order managers (SimBroker for backtest and simulation, TSOrderMgr for execution-backed accounts: live,
// Hub and mixed replay) and the time-series order kernel they share: projection, take-profit
// ladder, admission, intent bridges, checkpoints and takeover, and the backtest determinism helpers.
package orders
