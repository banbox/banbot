package common

import (
	"context"
	"time"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/trader"

	"github.com/banbox/banbot/marketstate"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/sqlitex"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"github.com/sasha-s/go-deadlock"
)

func (h *Core) Wallet(account string) *acct.VenueBalances {
	if h.Deps.Trading == nil {
		return nil
	}
	return h.Deps.Trading.Wallet(account)
}

func (h *Core) OpenOrders(account string) (map[int64]*ormo.InOutOrder, *deadlock.Mutex) {
	if h.Deps.Orders == nil {
		return nil, nil
	}
	return h.Deps.Orders.GetOpenODs(account)
}

func (h *Core) TaskID(account string) int64 {
	if h.Deps.Orders == nil {
		return -1
	}
	return h.Deps.Orders.GetTaskID(account)
}

func (h *Core) OrderConn(write bool) (*ormo.Queries, *sqlitex.TrackedDB, *errs.Error) {
	if h.Deps.Orders == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	return h.Deps.Orders.Conn(h.Deps.Context(), write)
}

func (h *Core) OrderReadConn(ctx context.Context) (*ormo.Queries, *sqlitex.TrackedDB, *errs.Error) {
	if h.Deps.Orders == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	return h.Deps.Orders.ReadConn(ctx)
}

// accountExchange is the trading venue of an account (the broker of the markets it trades). An account without a
// broker market, or one that trades several venues, yields the typed not-supported error.
func (h *Core) AccountExchange(account string) (banexg.Venue, *errs.Error) {
	if h.Deps.Markets.Len() == 0 {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime markets are required")
	}
	return h.Deps.Markets.AccountExchange(account)
}

// symbolMarket is the market that serves a canonical symbol, nil when no market of the runtime does.
func (h *Core) SymbolMarket(symbol string) *exgmarket.MarketCtx {
	if h.Deps.Symbols == nil {
		return nil
	}
	return h.Deps.Symbols.MarketForSymbol(symbol)
}

// symbolIsContract reports whether a canonical symbol is a contract of the runtime's catalog.
func (h *Core) SymbolIsContract(symbol string) bool {
	if h.Deps.Symbols == nil {
		return false
	}
	ins, err := h.Deps.Symbols.Resolve(symbol)
	return err == nil && ins.IsContract()
}

// marketRefs lists the runtime's markets (label, profile, data venue, trading venue, venue market type).
func (h *Core) MarketRefs() []core.MarketRef {
	refs := h.Deps.Core.MarketRefs()
	if refs == nil {
		refs = []core.MarketRef{}
	}
	return refs
}

func (h *Core) StartAt() int64 {
	if h.Deps.Core != nil {
		return h.Deps.Core.StartAt()
	}
	return 0
}

func (h *Core) NoEnterUntil(account string) int64 {
	if h.Deps.Core == nil {
		return 0
	}
	until, _ := h.Deps.Core.NoEnterUntilFor(account)
	return until
}

func (h *Core) RunEnv() string {
	if h.Deps.Core != nil {
		return h.Deps.Core.EnvKind().String()
	}
	return ""
}

func (h *Core) NowMS() int64 {
	if h.Deps.Clock != nil {
		return h.Deps.Clock.TimeMS()
	}
	return 0
}

// price is the latest price of a pair name (`label@symbol`, or a symbol one market lists); 0 when unknown or the
// symbol is ambiguous across markets.
func (h *Core) Price(pair string) float64 {
	if h.Deps.Market == nil || h.Deps.Market.Prices == nil || h.Deps.Symbols == nil {
		return 0
	}
	label, symbol := h.Deps.Symbols.SplitPairName(pair)
	// Lookup treats a market argument, even "", as a filter: pass it only when the name states one
	var market []string
	if label != "" {
		market = []string{label}
	}
	ins, err := h.Deps.Symbols.Lookup(symbol, market...)
	if err != nil || ins == nil {
		return 0
	}
	return h.PriceSid(ins.ID)
}

// priceSid is the latest price of an instrument.
func (h *Core) PriceSid(sid int32) float64 {
	if h.Deps.Market == nil || h.Deps.Market.Prices == nil {
		return 0
	}
	return h.Deps.Market.Prices.GetPriceSafeExpAt(h.NowMS(), sid, "", marketstate.PriceExpireMS)
}

// ccyPrice is the latest price of a currency in the account's base currency.
func (h *Core) CcyPrice(code string) float64 {
	if h.Deps.Market == nil || h.Deps.Market.Prices == nil {
		return 0
	}
	return h.Deps.Market.Prices.GetCcyPriceAt(h.NowMS(), code, "", marketstate.PriceExpireMS)
}

// jobs returns the jobs of an account by `pair_timeframe`, where pair is the configured name of the instrument
// (`label@symbol` when several markets list the symbol, so two markets never share a key).
func (h *Core) Jobs(account string) map[string]map[string]*strat.StratJob {
	if h.Deps.Strategies == nil {
		return nil
	}
	res := make(map[string]map[string]*strat.StratJob)
	for key, items := range h.Deps.Strategies.JobMapsView(account) {
		name := ""
		if h.Deps.Symbols != nil {
			name = h.Deps.Symbols.PairName(h.Deps.Symbols.BySID(key.Sid))
		}
		if name == "" {
			for _, job := range items {
				if job != nil && job.Ins != nil {
					name = job.Ins.Symbol
					break
				}
			}
		}
		res[name+"_"+key.TF] = items
	}
	return res
}

func (h *Core) ConfigView() *config.Config {
	return h.Deps.ConfigView()
}

// symbolMap lists the instruments of every market of the runtime by canonical symbol (symbols are unique across
// the markets of one runtime).
func (h *Core) SymbolMap() map[string]*orm.Instrument {
	if h.Deps.Symbols == nil || h.Deps.Core == nil {
		return nil
	}
	res := make(map[string]*orm.Instrument)
	for _, market := range h.Deps.Markets.List() {
		for symbol, ins := range h.Deps.Symbols.MarketSymbols(market) {
			if _, ok := res[symbol]; !ok {
				res[symbol] = ins
			}
		}
	}
	return res
}

// delegatedAccessKey marks requests of routes mounted by RegisterBotAPI, whose
// caller owns authentication and authorization.
type DelegatedAccessKey struct{}

type FnAccCB = func(acc string) error

func WrapAccount(c *fiber.Ctx, cb FnAccCB) error {
	account := c.Get("X-Account")
	if account == "" {
		return fiber.NewError(fiber.StatusBadRequest, "header `X-Account` missing")
	}
	// Deny by default: a request that never passed an auth middleware carries no
	// account grants and must not reach the callback. Only an embedding caller that
	// mounted the routes through RegisterBotAPI (access control delegated) skips it.
	roles, ok := c.Locals("accounts").(map[string]string)
	if !ok {
		if delegated, _ := c.Locals(DelegatedAccessKey{}).(bool); delegated {
			return cb(account)
		}
		return fiber.NewError(fiber.StatusForbidden, "account unauthorized")
	}
	if _, allowed := roles[account]; !allowed {
		return fiber.NewError(fiber.StatusForbidden, "account unauthorized")
	}
	return cb(account)
}

// executionAccount reports whether orders of this runtime are owned by an
// execution account, and whether that account is remote (behind a Hub).
func (h *Core) ExecutionAccount(account string) (currency string, metrics strat.AccountMetrics, backed, remote bool) {
	return trader.ExecutionAccountBalance(h.Deps, account)
}

const ErrExecutionOwnedPosition = "positions belong to the execution account; close the strategy orders instead of sending a raw exchange order"

const ErrNoAccountBinding = "this robot has neither an order manager nor an execution account binding for the account (factor-only Hub robot); account balance, orders and exchange data are unavailable here"

const ErrNoOrderManager = "this robot has no order manager for the account, so strategy orders cannot be closed from the dashboard"

const ErrHubPrivateData = "this robot holds no account credentials; private exchange data is available from the Hub account owner only"

// unboundAccount reports a runtime that can answer nothing about the account:
// it has no order manager and its orders are not owned by an execution account
// either. A factor-only Hub robot normally has a read-only ords.HubAccountReader
// binding (entry/engine_factor_hub.go) and is then execution-backed; only a runtime
// without one lands here.
func (h *Core) UnboundAccount(account string) bool {
	if h.OrderReadExecutionBacked(account) {
		return false
	}
	// Only data-mode runtimes (no legacy trading composition at all) are refused;
	// a legacy runtime always builds its order manager before the API starts.
	if h.Deps.Core == nil || h.Deps.Core.Mode() != core.ModeData {
		return false
	}
	return h.Deps.Trading == nil || h.Deps.Trading.OrderManager(account) == nil
}

func (h *Core) OrderReadExecutionBacked(account string) bool {
	if h.GatewayRead {
		return h.Deps.ExecutionBacked()
	}
	_, _, backed, _ := h.ExecutionAccount(account)
	return backed
}

func (h *Core) DisplayLocation(zone string) (*time.Location, error) {
	if zone != "" {
		return (*config.Config)(nil).ResolveDisplayLocation(zone)
	}
	if h.Deps != nil && h.Deps.Config != nil {
		return h.Deps.Config.Location(), nil
	}
	return btime.DisplayLocation(), nil
}
