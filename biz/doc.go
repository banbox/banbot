// Package biz holds the runtime state the business sub-packages share: RuntimeDeps, TradingState (the per-account
// order-manager and wallet registries plus the typed service slots of the packages above), the execution binding with
// its Hub/Shared bridge configurations and the runtime ports (Forker, NotificationTester). It contains no order
// manager and no strategy dispatch. Dependency order of the business layer (a package imports only packages to its
// left, enforced by internal/archtest): biz/dashboard, biz/account, biz, control | tools/dataio, biz/rolls,
// biz/orders, biz/trader.
package biz
