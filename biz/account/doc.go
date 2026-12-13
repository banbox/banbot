// Package account is the accounting layer: AccountLedger (the simulated account book), the VenueBalances read
// view, Account (an order manager with its wallet, valuation source and optional hooks) and the IOrderMgr contract
// every order manager implements. It does not know RuntimeDeps: a wallet binds through WalletEnv, an Account takes its
// valuation and open-order sources as interfaces.
package account
