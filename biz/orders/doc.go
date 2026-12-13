// Package orders holds the order managers (SimBroker for backtest and simulation, SharedOrderMgr for mixed replay,
// HubOrderMgr for execution-backed accounts) and the time-series order kernel they share: projection, take-profit
// ladder, admission, intent bridges, checkpoints and takeover, and the backtest determinism helpers.
package orders
