package account

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	dashboardpkg "github.com/banbox/banbot/biz/dashboard"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/refdata"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

// ItemWallet is the balance of one currency as VenueBalances shows it. It is a snapshot for reading: in a
// simulated account it is derived from the account ledger, in a real account from the venue's balance
// report. Nothing is accounted here.
//
// Available is cash free to use, Frozens the cash committed as margin, Pendings cash not settled yet
// (T+N proceeds, declared dividends); the real-account snapshot keeps the venue's single "used" figure under
// the key "*". UnrealizedPOL is the open profit of margined positions settled in this currency and Withdraw
// cash taken out of trading.
//
// A venue report (Reported) follows banexg's balance identity instead: VenueTotal is the equity, open profit
// included, Available the venue's free amount and Used the rest (Free+Used = Total), so the open profit is
// already inside them and must not be added again.
type ItemWallet struct {
	Coin          string
	Available     float64
	Pendings      map[string]float64
	Frozens       map[string]float64
	UnrealizedPOL float64
	UsedUPol      float64
	Withdraw      float64
	Reported      bool
	VenueTotal    float64
	lock          deadlock.Mutex
}

// VenueBalances is the read view of one account's money, and the cache of a real account's venue balances.
//
// A simulated account (back-test, dry run without a venue) is backed by an AccountLedger (a separate type): the
// in-memory ledger.Book is the source of truth for cash, positions, fees and margin, and every figure here is
// read from it. A real account is backed by the venue's balance report (UpdateWalletByBalances), cached in
// Items. An account served by a shared or Hub ledger is not valued here at all: see Account.Metrics. The view
// never accounts anything itself: orders change the ledger through the order manager.
//
// Values "in legal" are amounts in the account's base currency (config base_currency), converted by the
// account's FX provider: fixed rates of config fx_rates, else the price of an instrument quoting the pair.
// A currency without a rate is not valued and is reported by Unpriced; it is never assumed to be worth 1 or 0.
type VenueBalances struct {
	Items           map[string]*ItemWallet
	Account         string
	IsWatch         bool
	ledger          *AccountLedger
	fx              *ledgerFX
	base            string
	runtimeSymbols  *ormCatalog.Catalog
	RuntimeMarkets  *exgmarket.Markets
	runtimeContract bool
	RuntimeCore     *core.State
	runtimeDash     *dashboardpkg.Hub
	runtimeClock    *btime.ClockState
	runtimeCtx      context.Context
	runtimePrices   *marketstate.PriceState
	runtimeConfig   *config.Spec
	RuntimeAccounts *rtenv.AccountBook
	runtimeBacktest bool
	// itemsVer is the ledger version Items was derived from.
	ItemsVer uint64
	// syncMS is the wall-clock time of the last successful FetchBalance applied
	// to this wallet. WebSocket pushes are not counted since they may drift silently.
	SyncMS   atomic.Int64
	syncLock sync.Mutex
	// skipWarned records currencies already reported as having no conversion rate.
	skipWarned sync.Map
	peakMu     sync.Mutex
	peakEquity float64
	shortage   fundShortageLog
}

// WalletStaleMS is the max age of exchange balances before they are fetched
// again on demand (before entering orders or displaying wallets).
// 余额距上次主动拉取超过此时长时，下单或展示前会自动重新拉取
const WalletStaleMS = int64(60 * 60 * 1000)

// newVenueBalances creates an empty wallet for account. Wallets are owned by a
// runtime (TradingState) or by the order manager that created them; there is
// no process-wide wallet registry.
func NewVenueBalances(account string) *VenueBalances {
	return &VenueBalances{
		Items:   map[string]*ItemWallet{},
		Account: account,
	}
}

// nowMS is the bound runtime clock time, 0 without a clock.
func (w *VenueBalances) nowMS() int64 {
	if w == nil || w.runtimeClock == nil {
		return 0
	}
	return w.runtimeClock.TimeMS()
}

// walletEnv is what a wallet reads of its runtime: the catalog, markets, clock, prices, configuration and the
// dashboard it publishes balance changes to. The runtime builds it (see bindWalletOf).
type WalletEnv struct {
	Context  context.Context // runtime lifetime; the lazy loads of the stored FX rates run under it
	Symbols  *ormCatalog.Catalog
	Markets  *exgmarket.Markets
	Contract bool // the account's wallet follows the contract model (see accountTradesContracts)
	Core     *core.State
	Dash     *dashboardpkg.Hub
	Clock    *btime.ClockState
	Prices   *marketstate.PriceState
	Config   *config.Spec
	Accounts *rtenv.AccountBook
	Storage  *storage.Storage
}

// bind binds the typed state the view reads. A simulated account gets its ledger here; a real account has none
// and shows the venue's balances.
func (w *VenueBalances) Bind(env WalletEnv) {
	if w == nil {
		return
	}
	w.runtimeSymbols = env.Symbols
	w.RuntimeMarkets = env.Markets
	w.runtimeContract = env.Contract
	w.RuntimeCore = env.Core
	w.runtimeDash = env.Dash
	w.runtimeClock = env.Clock
	w.runtimeCtx = env.Context
	w.runtimePrices = env.Prices
	w.runtimeConfig = env.Config
	w.RuntimeAccounts = env.Accounts
	w.runtimeBacktest = env.Core != nil && env.Core.IsBacktest()
	var fixed map[string]float64
	if env.Config != nil {
		if cfg := env.Config.View(); cfg != nil {
			fixed = cfg.FxRates
			if cfg.BaseCurrency != "" {
				w.base = cfg.BaseCurrency
			}
		}
	}
	if w.fx == nil {
		w.fx = &ledgerFX{}
	}
	w.fx.Bind(env.Symbols, w.runtimePrices, fixed)
	w.fx.Series = nil
	if env.Storage != nil && env.Symbols != nil {
		// Pairs no instrument of the run prices fall back to the stored fx_rate series (or the data venue's
		// BASE/QUOTE daily close), as of the runtime clock.
		rates := refdata.NewFXRates(env.Context, refdata.FXOptions{Base: w.base, Loader: refdata.NewFXStoreLoader(
			ormSeries.NewSeriesStore(ormSeries.NewSeriesRepo(env.Storage)), env.Symbols, refdata.FXStoreOptions{})})
		w.fx.Series = func(from, to string) (float64, bool) {
			return rates.Rate(from, to, w.nowMS())
		}
	}
	if w.ledger != nil {
		w.ledger.Bind(env.Context, env.Symbols, w.runtimePrices, w.fx, w.logLedger)
		w.ledger.isolatedMode = w.isolatedModeOf
	}
}

// isolatedModeOf reports whether the contracts of ins run in isolated margin for this account
// (config margin_mode: markets.<market> over accounts.<account> over the root).
func (w *VenueBalances) isolatedModeOf(ins *orm.Instrument) bool {
	if w == nil || w.runtimeConfig == nil || ins == nil {
		return false
	}
	cfg := w.runtimeConfig.View()
	if cfg == nil {
		return false
	}
	return cfg.MarginModeOf(w.Account, w.runtimeSymbols.MarketLabel(ins)) == config.MarginIsolated
}

func (w *VenueBalances) logLedger(msg string, fields ...any) {
	if w.RuntimeCore == nil {
		return
	}
	zf := make([]zap.Field, 0, len(fields)/2+1)
	for i := 0; i+1 < len(fields); i += 2 {
		zf = append(zf, zap.Any(fmt.Sprint(fields[i]), fields[i+1]))
	}
	w.RuntimeCore.Log().Warn(msg, append(zf, zap.String("acc", w.Account))...)
}

func (w *VenueBalances) EnvReal() bool {
	return w != nil && w.RuntimeCore != nil && w.RuntimeCore.IsReal()
}

// Base is the account's base currency: config base_currency, else the only currency the wallet was funded
// with. "" when neither says.
func (w *VenueBalances) Base() string {
	if w == nil {
		return ""
	}
	return w.base
}

// Ledger is the account ledger of a simulated account, nil for a real account (and before SetWallets).
func (w *VenueBalances) Ledger() *AccountLedger {
	if w == nil {
		return nil
	}
	return w.ledger
}

// ensureLedger creates the ledger of a simulated account.
func (w *VenueBalances) EnsureLedger() (*AccountLedger, error) {
	if w.ledger != nil {
		return w.ledger, nil
	}
	if w.EnvReal() {
		return nil, fmt.Errorf("account %s is a real account: its money is the venue's, there is no simulated ledger", w.Account)
	}
	if w.base == "" {
		return nil, fmt.Errorf("account %s has no base currency: set base_currency", w.Account)
	}
	if w.fx == nil {
		w.fx = &ledgerFX{}
	}
	ledger, err := newAccountLedger(w.Account, w.base)
	if err != nil {
		return nil, err
	}
	ledger.Bind(w.runtimeCtx, w.runtimeSymbols, w.runtimePrices, w.fx, w.logLedger)
	ledger.isolatedMode = w.isolatedModeOf
	w.ledger = ledger
	return ledger, nil
}

// Total is the currency's value, with (equity) or without (cash) the open profit. A venue report states the
// equity itself; a ledger account adds it up from Available+Withdraw+Pendings+Frozens.
func (iw *ItemWallet) Total(withUpol bool) float64 {
	sumVal := iw.Used()
	iw.lock.Lock()
	defer iw.lock.Unlock()
	if iw.Reported {
		if withUpol {
			return iw.VenueTotal
		}
		return iw.VenueTotal - iw.UnrealizedPOL
	}
	sumVal += iw.Available + iw.Withdraw
	if withUpol {
		sumVal += iw.UnrealizedPOL
	}
	return sumVal
}

// Used is the cash that is not free: margin (Frozens) and unsettled cash (Pendings).
func (iw *ItemWallet) Used() float64 {
	iw.lock.Lock()
	sumVal := SumWalletMap(iw.Pendings) + SumWalletMap(iw.Frozens)
	iw.lock.Unlock()
	return sumVal
}

func SumWalletMap(values map[string]float64) float64 {
	if len(values) == 1 {
		for _, v := range values {
			return v
		}
	}
	var scratch [16]string
	var total float64
	for _, key := range sortedWalletKeys(values, scratch[:0]) {
		total += values[key]
	}
	return total
}

func sortedWalletKeys[V any](values map[string]V, keys []string) []string {
	if len(values) > cap(keys) {
		keys = make([]string, 0, len(values))
	}
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func newItemWallet(coin string) *ItemWallet {
	return &ItemWallet{Coin: coin, Pendings: make(map[string]float64), Frozens: make(map[string]float64)}
}

// SetWallets funds a simulated account: the ledger is emptied (positions included) and data deposited,
// currency by currency. On a real account it only replaces the shown balances.
func (w *VenueBalances) SetWallets(data map[string]float64) {
	if w.base == "" && len(data) == 1 {
		for k := range data {
			w.base = k
		}
	}
	if !w.EnvReal() && w.base != "" {
		ledger, err := w.EnsureLedger()
		if err == nil {
			err = ledger.Reset()
		}
		for _, k := range slices.Sorted(maps.Keys(data)) {
			if err == nil && data[k] > 0 {
				err = ledger.Deposit(k, data[k], w.nowMS())
			}
		}
		if err != nil {
			panic(fmt.Sprintf("fund simulated account %s: %v", w.Account, err))
		}
		w.ItemsVer = 0
		w.refreshItems()
		peak, _ := w.Equity()
		w.peakMu.Lock()
		w.peakEquity = peak
		w.peakMu.Unlock()
		return
	}
	var total float64
	for k, v := range data {
		item, ok := w.Items[k]
		if !ok {
			item = newItemWallet(k)
			w.Items[k] = item
		}
		item.lock.Lock()
		item.Available, item.UnrealizedPOL, item.UsedUPol = v, 0, 0
		item.Reported, item.VenueTotal = false, 0
		item.Frozens, item.Pendings = make(map[string]float64), make(map[string]float64)
		item.lock.Unlock()
		if rate, ok := w.RateOf(k); ok && v > 0 {
			total += v * rate
		}
	}
	w.peakMu.Lock()
	w.peakEquity = total
	w.peakMu.Unlock()
}

// refreshItems derives Items from the ledger when it changed since the last call.
func (w *VenueBalances) refreshItems() {
	l := w.ledger
	if l == nil || (w.ItemsVer == l.Ver && l.Ver != 0) {
		return
	}
	w.ItemsVer = l.Ver
	balances := l.Balances()
	for coin, bal := range balances {
		item := w.Items[coin]
		if item == nil {
			item = newItemWallet(coin)
			w.Items[coin] = item
		}
		item.lock.Lock()
		item.Available = bal.Free
		item.Withdraw = bal.Withdrawn
		item.UnrealizedPOL = bal.Unrealized
		item.UsedUPol = 0
		setWalletStar(item.Frozens, bal.Margin)
		setWalletStar(item.Pendings, bal.Unsettled)
		item.lock.Unlock()
	}
	for coin, item := range w.Items {
		if _, ok := balances[coin]; !ok {
			item.lock.Lock()
			item.Available, item.Withdraw, item.UnrealizedPOL, item.UsedUPol = 0, 0, 0, 0
			clear(item.Frozens)
			clear(item.Pendings)
			item.lock.Unlock()
		}
	}
}

func setWalletStar(m map[string]float64, v float64) {
	if v == 0 {
		delete(m, "*")
		return
	}
	m["*"] = v
}

// DumpAvas returns the cash of every currency (free, margin and unsettled), the amounts SetWallets takes to
// restore the account's money.
func (w *VenueBalances) DumpAvas() map[string]float64 {
	w.refreshItems()
	res := make(map[string]float64)
	for k, v := range w.Items {
		if w.ledger != nil {
			res[k] = v.Total(false) - v.Withdraw
		} else {
			res[k] = v.Available
		}
	}
	return res
}

// Get returns the balance of a currency (an empty one when the account holds none).
func (w *VenueBalances) Get(code string) *ItemWallet {
	w.refreshItems()
	wallet, ok := w.Items[code]
	if !ok {
		wallet = newItemWallet(code)
		w.Items[code] = wallet
	}
	return wallet
}

// RateToBase is the value of one unit of currency in the base currency as the wallet knows it now (fixed
// rates, last prices, stored series). ok is false when no rate is known: callers must flag the amount as
// unavailable instead of using 0.
func (w *VenueBalances) RateToBase(currency string) (float64, bool) {
	if w == nil {
		return 0, false
	}
	return w.RateOf(currency)
}

// rateToBase converts one unit of currency to the base currency. ok is false when no rate is known.
func (w *VenueBalances) RateOf(currency string) (float64, bool) {
	if w.base == "" || currency == w.base {
		// without a base currency nothing can be converted: only a single-currency wallet is summed
		return 1, w.base != "" || len(w.Items) <= 1
	}
	if w.fx == nil {
		return 0, false
	}
	return w.fx.rate(currency, w.base)
}

// Value prices a simulated account in its base currency from the ledger: cash, receivables and positions
// at their marks. Available is false when a mark or a conversion rate is missing; the amounts must then not
// be used (Missing* say what is missing).
func (w *VenueBalances) Value() (ledger.AccountValue, error) {
	if w == nil || w.ledger == nil {
		return ledger.AccountValue{}, fmt.Errorf("account has no ledger")
	}
	return w.ledger.Value()
}

// equity is the account's value in the base currency and whether it is known now. For a simulated account
// an unknown value (missing rate or mark) returns the last known one with ok=false.
func (w *VenueBalances) Equity() (float64, bool) {
	if w.ledger != nil {
		v, err := w.ledger.Value()
		if err != nil || !v.Available {
			return w.ledger.lastGood.Equity.InexactFloat64() + w.ledger.withdrawnBase(), false
		}
		return v.Equity.InexactFloat64() + w.ledger.withdrawnBase(), true
	}
	total, ok := 0.0, true
	for _, key := range slices.Sorted(maps.Keys(w.Items)) {
		amount := w.Items[key].Total(true)
		if amount == 0 {
			continue
		}
		rate, known := w.RateOf(key)
		if !known {
			w.warnUnpriced(key)
			ok = false
			continue
		}
		total += amount * rate
	}
	return total, ok
}

func (w *VenueBalances) warnUnpriced(currency string) {
	if _, loaded := w.skipWarned.LoadOrStore(currency, struct{}{}); !loaded && w.RuntimeCore != nil {
		w.RuntimeCore.Log().Warn("wallet currency has no conversion rate to the base currency and is not valued (add the pair's data or fx_rates)",
			zap.String("acc", w.Account), zap.String("currency", currency), zap.String("base", w.base))
	}
}

// Unpriced lists what the account's value is missing now: currencies without a conversion rate ("FROM/TO")
// and instruments without a mark. Empty when the value is complete.
func (w *VenueBalances) Unpriced() []string {
	if w == nil {
		return nil
	}
	if w.ledger != nil {
		v, err := w.ledger.Value()
		if err != nil {
			return []string{err.Error()}
		}
		res := slices.Clone(v.MissingRates)
		for _, id := range v.MissingMarks {
			res = append(res, w.ledger.symbolOf(id))
		}
		return res
	}
	var res []string
	for _, key := range slices.Sorted(maps.Keys(w.Items)) {
		if w.Items[key].Total(true) == 0 {
			continue
		}
		if _, ok := w.RateOf(key); !ok {
			res = append(res, key+"/"+w.base)
		}
	}
	return res
}

type LegalValueKind uint8

const (
	LegalValueAvailable LegalValueKind = iota
	LegalValueTotal
	LegalValueUnrealizedPOL
	LegalValueWithdraw
)

// LegalValue sums one figure of the wallet in the base currency. symbols restricts it to those currencies
// (nil = the whole account).
//
// For a simulated account without a currency filter the figures come from the ledger's valuation:
// Total is the equity (cash, receivables, positions at their marks; withUPol=false leaves the open profit
// out and values positions at cost), Available the funds free for new positions (equity less the value of
// fully paid holdings and the initial margin of margined positions), plus the withdrawn cash in Total.
func (w *VenueBalances) LegalValue(kind LegalValueKind, symbols []string, withUPol bool) float64 {
	if w == nil {
		return 0
	}
	if w.ledger != nil && len(symbols) == 0 {
		switch kind {
		case LegalValueWithdraw:
			return w.ledger.withdrawnBase()
		case LegalValueUnrealizedPOL:
			return w.ledger.valueOrLast().Unrealized.InexactFloat64()
		case LegalValueAvailable:
			free, _ := w.ledger.FreeFunds()
			return free
		default:
			v := w.ledger.valueOrLast()
			total := v.Equity.InexactFloat64() + w.ledger.withdrawnBase()
			if !withUPol {
				total -= v.Unrealized.InexactFloat64()
			}
			return total
		}
	}
	w.refreshItems()
	keys := symbols
	if len(keys) == 0 {
		keys = slices.Sorted(maps.Keys(w.Items))
	}
	total := 0.0
	for _, key := range keys {
		item, ok := w.Items[key]
		if !ok {
			continue
		}
		var amount float64
		switch kind {
		case LegalValueAvailable:
			amount = item.Available
		case LegalValueTotal:
			amount = item.Total(withUPol)
		case LegalValueUnrealizedPOL:
			amount = item.UnrealizedPOL
		case LegalValueWithdraw:
			amount = item.Withdraw
		}
		if amount == 0 {
			continue
		}
		rate, known := w.RateOf(key)
		if !known {
			w.warnUnpriced(key)
			continue
		}
		total += amount * rate
	}
	return total
}

func (w *VenueBalances) AvaLegal(symbols []string) float64 {
	return w.LegalValue(LegalValueAvailable, symbols, false)
}

func (w *VenueBalances) TotalLegal(symbols []string, withUPol bool) float64 {
	return w.LegalValue(LegalValueTotal, symbols, withUPol)
}

// EquityWithOrders is the account value now in the base currency. A simulated account reads it from the
// ledger (the orders are not needed: positions are valued at their marks). A real account trading contracts
// adds the open profit of the given orders (marked more often than the balance report) to the venue's cash,
// and takes the venue's equity when the report states no open profit to subtract from it.
func (w *VenueBalances) EquityWithOrders(orders []*ormo.InOutOrder) float64 {
	if w == nil {
		return 0
	}
	if w.ledger != nil {
		equity, _ := w.Equity()
		return equity
	}
	if !w.ContractMarket() || w.reportedByVenue() && (len(orders) == 0 || w.UnrealizedPOLLegal(nil) == 0) {
		return w.TotalLegal(nil, true)
	}
	equity := w.TotalLegal(nil, false)
	for _, od := range orders {
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			equity += od.Profit
		}
	}
	return equity
}

// reportedByVenue reports whether any balance comes from a venue report, whose total already holds the open
// profit.
func (w *VenueBalances) reportedByVenue() bool {
	for _, item := range w.Items {
		if item == nil {
			continue
		}
		item.lock.Lock()
		reported := item.Reported
		item.lock.Unlock()
		if reported {
			return true
		}
	}
	return false
}

// contractMarket reports whether the account trades contracts (real accounts: the venue reports their margin
// as used balance).
func (w *VenueBalances) ContractMarket() bool {
	return w != nil && w.runtimeContract
}

func (w *VenueBalances) UnrealizedPOLLegal(symbols []string) float64 {
	return w.LegalValue(LegalValueUnrealizedPOL, symbols, false)
}

func (w *VenueBalances) GetWithdrawLegal(symbols []string) float64 {
	return w.LegalValue(LegalValueWithdraw, symbols, false)
}

/*
WithdrawLegal
Withdraw cash from the balance, thereby prohibiting a portion of the money from being billed.
从余额提现，从而禁止一部分钱开单。

amount is in the base currency; it is taken from the free cash of the given currencies (nil = all) pro rata.
*/
func (w *VenueBalances) WithdrawLegal(amount float64, symbols []string) {
	if w == nil || !(amount > 0) {
		return
	}
	w.refreshItems()
	keys := symbols
	if len(keys) == 0 {
		keys = slices.Sorted(maps.Keys(w.Items))
	}
	type part struct {
		coin        string
		free, legal float64
		rate        float64
	}
	var parts []part
	total := 0.0
	for _, key := range keys {
		item, ok := w.Items[key]
		if !ok || !(item.Available > 0) {
			continue
		}
		rate, known := w.RateOf(key)
		if !known || !(rate > 0) {
			continue
		}
		parts = append(parts, part{key, item.Available, item.Available * rate, rate})
		total += item.Available * rate
	}
	if !(total > 0) {
		return
	}
	for _, p := range parts {
		draw := min(p.legal/total*amount/p.rate, p.free)
		if w.ledger != nil {
			if err := w.ledger.Withdraw(p.coin, draw, w.nowMS()); err != nil {
				w.logLedger("withdraw from simulated account failed", "currency", p.coin, "err", err.Error())
			}
			continue
		}
		item := w.Items[p.coin]
		item.lock.Lock()
		item.Withdraw += draw
		item.Available -= draw
		item.lock.Unlock()
	}
	w.refreshItems()
}

/*
FiatValue
Returns the value of the given currencies in the base currency. Returns all currencies if empty
返回给定币种折算为基础货币的价值。为空时返回所有币种
*/
func (w *VenueBalances) FiatValue(withUpol bool, symbols ...string) float64 {
	return w.LegalValue(LegalValueTotal, symbols, withUpol)
}

/*
TryUpdateStakePctAmt
Update single billing amount
Backtesting mode should call this method when the order is closed
更新单笔开单金额
回测模式应在订单平仓时调用此方法
*/
func (w *VenueBalances) TryUpdateStakePctAmt() {
	if w == nil || w.runtimeConfig == nil {
		return
	}
	cfg := w.runtimeConfig.View()
	if cfg == nil || cfg.StakePct <= 0 {
		return
	}
	rawLegal := w.TotalLegal(nil, true)
	legalValue := rawLegal
	// The stake is a position's notional value: an account trading margined instruments sizes it on the
	// leveraged equity.
	// 对于保证金品种，百分比开单应基于带杠杆的名义资产价值
	if w.ContractMarket() && cfg.Leverage > 1 {
		legalValue *= cfg.Leverage
	}
	// Round to the nearest tenth place
	// 四舍五入到十位
	pctAmt := math.Round(legalValue*cfg.StakePct/1000) * 10
	w.RuntimeAccounts.UpdateStakePctAmt(w.Account, func(current float64) float64 {
		if current == 0 {
			w.RuntimeCore.Log().Debug("set runtime StakePctAmt by stake_pct", zap.Float64("totalLegal", rawLegal),
				zap.Float64("amount", pctAmt))
			return pctAmt
		}
		if math.Abs(pctAmt/current-1) >= 0.2 {
			// Update only if total assets change by more than 20%
			// 总资产变化超过20%才更新
			w.RuntimeCore.Log().Debug("runtime stake amount changed by stake_pct", zap.Time("d", time.UnixMilli(w.nowMS())),
				zap.Float64("old", current), zap.Float64("new", pctAmt))
			return pctAmt
		}
		return current
	})
}

func UpdateWalletByBalances(wallets *VenueBalances, item *banexg.Balances) {
	if wallets == nil || item == nil {
		return
	}
	var items []*banexg.Asset
	var skips []string
	dashboard := wallets.runtimeDash.StreamFor(wallets.Account)
	changed := false
	for coin, it := range item.Assets {
		record, ok := wallets.Items[coin]
		// an emptied currency must overwrite what is shown; one never held needs no row
		if !ok && it.Total == 0 && it.Free == 0 && it.Used == 0 && it.UPol == 0 {
			continue
		}
		if !ok {
			changed = dashboard != nil
			record = newItemWallet(coin)
			wallets.Items[coin] = record
		}
		record.lock.Lock()
		changed = changed || dashboard != nil && (record.Available != it.Free || record.UnrealizedPOL != it.UPol || record.VenueTotal != it.Total)
		record.Available, record.UnrealizedPOL = it.Free, it.UPol
		record.Reported, record.VenueTotal = true, it.Total
		record.lock.Unlock()
		record.lock.Lock()
		if wallets.ContractMarket() {
			changed = changed || dashboard != nil && (record.Pendings["*"] != it.Used || record.Frozens["*"] != 0)
			record.Pendings["*"] = it.Used
			record.Frozens["*"] = 0
		} else {
			changed = changed || dashboard != nil && (record.Pendings["*"] != 0 || record.Frozens["*"] != it.Used)
			record.Pendings["*"] = 0
			record.Frozens["*"] = it.Used
		}
		record.lock.Unlock()
		coinPrice, priced := wallets.RateOf(coin)
		if !priced {
			skips = append(skips, coin)
			continue
		}
		items = append(items, &banexg.Asset{
			Code:  coin,
			Free:  it.Free,
			Used:  it.Used,
			UPol:  it.UPol,
			Total: it.Total * coinPrice,
		})
	}
	// Update single billing amount
	// 更新单笔开单金额
	wallets.TryUpdateStakePctAmt()
	wallets.observeWalletMetrics(nil, false)
	if changed {
		dashboard.Publish(dashboardpkg.Change{Balance: true}, "")
	}
	slices.SortFunc(items, func(a, b *banexg.Asset) int {
		return -int((a.Total - b.Total) * 100)
	})
	var msgList []string
	for _, it := range items {
		msgList = append(msgList, fmt.Sprintf("%s: %.5f/%.5f/%.5f", it.Code, it.Free, it.Used, it.UPol))
	}
	if len(skips) > 0 {
		log.Info(fmt.Sprintf("update balance skips: %s", strings.Join(skips, "  ")))
	}
	if len(msgList) > 0 {
		log.Debug(fmt.Sprintf("update balances %s: %s", wallets.Account, strings.Join(msgList, "  ")))
	}
}

// UpdateWalletByBalancesWithRuntime applies an exchange balance update using
// the wallet's bound Runtime price/core state. It is kept as a named entry
// point for exchange balance pushes.
func UpdateWalletByBalancesWithRuntime(wallets *VenueBalances, item *banexg.Balances) {
	UpdateWalletByBalances(wallets, item)
}

// LastSyncMS returns the wall-clock time of the last successful balance fetch, 0 if never.
func (w *VenueBalances) LastSyncMS() int64 {
	if w == nil {
		return 0
	}
	return w.SyncMS.Load()
}

// balanceExchange is the trading venue of the wallet's account. An account without a broker (a data-only market)
// yields the typed not-supported error.
func (w *VenueBalances) balanceExchange() (banexg.Venue, *errs.Error) {
	return w.RuntimeMarkets.AccountExchange(w.Account)
}

// SyncBalancesWith fetches balances from the given exchange (the wallet's bound
// exchange if nil), applies them to the wallet and records the sync time.
func (w *VenueBalances) SyncBalancesWith(exchange banexg.Venue) (*banexg.Balances, *errs.Error) {
	if w == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "wallet is required")
	}
	w.syncLock.Lock()
	defer w.syncLock.Unlock()
	return w.syncBalancesLocked(exchange)
}

func (w *VenueBalances) syncBalancesLocked(exchange banexg.Venue) (*banexg.Balances, *errs.Error) {
	if exchange == nil {
		var err *errs.Error
		if exchange, err = w.balanceExchange(); err != nil {
			return nil, err
		}
	}
	fetcher, err := exgvenue.Require[banexg.BalanceFetcher](exchange)
	if err != nil {
		return nil, err
	}
	rsp, err := fetcher.FetchBalance(map[string]interface{}{
		banexg.ParamAccount: w.Account,
	})
	if err != nil {
		return nil, err
	}
	UpdateWalletByBalances(w, rsp)
	w.SyncMS.Store(time.Now().UnixMilli())
	return rsp, nil
}

// RefreshIfStale fetches balances from the exchange when the last successful fetch
// is older than maxAgeMS (WalletStaleMS if <= 0). Concurrent callers share one fetch.
// 距上次主动拉取余额超过maxAgeMS时，自动从交易所拉取最新余额
func (w *VenueBalances) RefreshIfStale(maxAgeMS int64) *errs.Error {
	if w == nil || !w.EnvReal() {
		return nil
	}
	return w.RefreshIfStaleWith(nil, maxAgeMS)
}

// RefreshIfStaleWith is RefreshIfStale using the given exchange (the wallet's bound
// exchange if nil). The caller is responsible for checking the environment is real.
func (w *VenueBalances) RefreshIfStaleWith(exchange banexg.Venue, maxAgeMS int64) *errs.Error {
	if w == nil {
		return nil
	}
	if maxAgeMS <= 0 {
		maxAgeMS = WalletStaleMS
	}
	if time.Now().UnixMilli()-w.SyncMS.Load() < maxAgeMS {
		return nil
	}
	w.syncLock.Lock()
	defer w.syncLock.Unlock()
	if time.Now().UnixMilli()-w.SyncMS.Load() < maxAgeMS {
		return nil
	}
	if _, err := w.syncBalancesLocked(exchange); err != nil {
		return err
	}
	log.Info("refreshed stale wallet balances", zap.String("acc", w.Account))
	return nil
}
