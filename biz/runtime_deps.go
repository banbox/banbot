package biz

import (
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

// DataDeps returns the data-side dependency set bound by the composition root; nil when none was bound.
func (d *RuntimeDeps) DataDeps() *data.RuntimeDeps {
	if d == nil {
		return nil
	}
	return d.Data
}

// symbolMarket returns the market that serves a canonical symbol: the market of its instrument, else the
// runtime's only market (a symbol no catalog knows, a runtime without a catalog). nil with several markets and
// no match: nothing guesses a venue. The nil result is usable: its DataExchange/PaperExchange are nil.
func symbolMarket(symbols *ormCatalog.Catalog, markets *exgmarket.Markets, symbol string) *exgmarket.MarketCtx {
	if symbols != nil && symbols.Markets().Len() > 0 {
		return symbols.MarketForSymbol(symbol)
	}
	return onlyMarket(markets)
}

// instrumentMarket is symbolMarket for an instrument at hand.
func InstrumentMarket(symbols *ormCatalog.Catalog, markets *exgmarket.Markets, ins *orm.Instrument) *exgmarket.MarketCtx {
	if symbols != nil && symbols.Markets().Len() > 0 {
		return symbols.MarketFor(ins)
	}
	return onlyMarket(markets)
}

func onlyMarket(markets *exgmarket.Markets) *exgmarket.MarketCtx {
	if markets.Len() != 1 {
		return nil
	}
	return markets.First()
}

// MarketFor returns the market of an instrument of this runtime (see symbolMarket).
func (d *RuntimeDeps) MarketFor(ins *orm.Instrument) *exgmarket.MarketCtx {
	if d == nil {
		return nil
	}
	return InstrumentMarket(d.Symbols, d.Markets, ins)
}

// sidSymbol is the symbol of an instrument id ("" when the catalog does not know it).
func (d *RuntimeDeps) SidSymbol(sid int32) string {
	if d == nil || d.Symbols == nil {
		return ""
	}
	if ins := d.Symbols.BySID(sid); ins != nil {
		return ins.Symbol
	}
	return ""
}

// symbolSid maps a symbol name of an external bridge (Hub/shared order bridge instruments, keyed by symbol) to
// the sid of the runtime's instrument; 0 when the catalog has none or the symbol is ambiguous across markets.
func (d *RuntimeDeps) SymbolSid(symbol string) int32 {
	if d == nil || d.Symbols == nil || symbol == "" {
		return 0
	}
	if ins, err := d.Symbols.Lookup(symbol); err == nil && ins != nil {
		return ins.ID
	}
	return 0
}

// MarketForSymbol returns the market of a canonical symbol of this runtime (see symbolMarket).
func (d *RuntimeDeps) MarketForSymbol(symbol string) *exgmarket.MarketCtx {
	if d == nil {
		return nil
	}
	return symbolMarket(d.Symbols, d.Markets, symbol)
}

// accountTradesContracts reports whether an account's wallet follows the contract model (margin frozen, the
// orders' unrealized profit outside the balance): one of the markets the account trades is a contract market.
// An account no market names (a paper or test account) is judged by every market of the runtime.
func accountTradesContracts(markets *exgmarket.Markets, account string) bool {
	bound, contract, anyContract := false, false, false
	for _, market := range markets.List() {
		isContract := banexg.IsContract(market.Type)
		anyContract = anyContract || isContract
		if market.TradedBy(account) {
			bound = true
			contract = contract || isContract
		}
	}
	if bound {
		return contract
	}
	return anyContract
}

// bindWalletOf binds a wallet of this runtime to the runtime's catalog, markets, clock, prices and configuration.
func BindWalletOf(w *accountpkg.VenueBalances, d *RuntimeDeps) {
	if w == nil {
		return
	}
	env := accountpkg.WalletEnv{Context: d.Context(), Symbols: d.Symbols, Markets: d.Markets, Contract: accountTradesContracts(d.Markets, w.Account),
		Core: d.Core, Clock: d.Clock, Config: d.Config, Accounts: d.Accounts, Storage: d.Storage}
	if d.Trading != nil {
		env.Dash = &d.Trading.dashboard
	}
	if d.Market != nil {
		env.Prices = d.Market.Prices
	}
	w.Bind(env)
}
