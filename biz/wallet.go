package biz

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/com"
	"github.com/sasha-s/go-deadlock"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

var (
	accWallets = make(map[string]*BanWallets)
)

type ItemWallet struct {
	Coin          string             // Coin code, not pair 币代码，非交易对
	Available     float64            // Available balance 可用余额
	Pendings      map[string]float64 // Lock the amount when buying or selling. The key can be the order id. 买入卖出时锁定金额，键可以是订单id
	Frozens       map[string]float64 // Long-term frozen amount for short orders, etc. The key can be the order ID. 空单等长期冻结金额，键可以是订单id
	UnrealizedPOL float64            // The public unrealized profit and loss of this currency, used by the contract, can be deducted from the margin of other orders. Recalculated every bar. 此币的公共未实现盈亏，合约用到，可抵扣其他订单保证金占用。每个bar重新计算
	UsedUPol      float64            // Used unrealized profit and loss (used as margin for other orders). 已占用的未实现盈亏（用作其他订单的保证金）
	Withdraw      float64            // Cash withdrawal from balance will not be used for trading. 从余额提现的，不会用于交易
	lock          deadlock.Mutex
	// pendKeys/frozKeys cache the sorted keys of Pendings/Frozens for Used (guarded by lock).
	// They are re-validated against the live map on every use, so direct map edits stay safe.
	pendKeys []string
	frozKeys []string
	// lastMarginNeed is the shortfall of the last failed setMargin (read right after it, by the same caller).
	lastMarginNeed float64
}

type BanWallets struct {
	Items             map[string]*ItemWallet
	Account           string
	IsWatch           bool
	runtimeSymbols    *orm.SymbolState
	runtimeExg        banexg.BanExchange
	runtimeCore       *core.State
	runtimeClock      *btime.ClockState
	runtimePrices     *com.PriceState
	runtimeConfig     *config.Snapshot
	runtimeAccounts   map[string]*config.AccountConfig
	runtimeAccountsMu *sync.RWMutex
	runtimeBacktest   bool
	runtimeBTLegacy   bool
	runtimeBTStrict   bool
	runtimeCharge     bool
	runtimeMargin     float64
	runtimeBound      bool
	// syncMS is the wall-clock time of the last successful FetchBalance applied
	// to this wallet. WebSocket pushes are not counted since they may drift silently.
	syncMS   atomic.Int64
	syncLock sync.Mutex
	// skipWarned records coins already reported by calcLegal as having no valid
	// mark price, so the (per-bar, high frequency) warning is emitted once per coin.
	skipWarned    sync.Map
	peakMu        sync.Mutex
	peakEquity    float64
	shortage      fundShortageLog
	odIDCache     idOrderCache
	odViewCache   idOrderCache
	odEquityCache idOrderCache
}

// WalletStaleMS is the max age of exchange balances before they are fetched
// again on demand (before entering orders or displaying wallets).
// 余额距上次主动拉取超过此时长时，下单或展示前会自动重新拉取
const WalletStaleMS = int64(60 * 60 * 1000)

const ()

var ()

/*
InitFakeWallets
Initialize a wallet object from a configuration file
从配置文件初始化一个钱包对象
*/
func InitFakeWallets(symbols ...string) {
	updates := make(map[string]float64)
	if len(symbols) == 0 {
		updates = config.WalletAmounts
	} else {
		for _, s := range symbols {
			amount, ok := config.WalletAmounts[s]
			if ok {
				updates[s] = amount
			}
		}
	}
	wallets := GetWallets(config.DefAcc)
	wallets.SetWallets(updates)
	wallets.TryUpdateStakePctAmt()
	resetLegacyWalletPeaks()
}

// InitFakeWalletsWithRuntimeDeps initializes the wallet owned by an explicit
// runtime. It never writes the package-level wallet registry.
func InitFakeWalletsWithRuntimeDeps(deps RuntimeDeps, symbols ...string) *BanWallets {
	if deps.Trading == nil {
		// This constructor returns no error, and allocating into this value copy
		// would make the new wallet unreachable by the runtime owner.
		panic("runtime fake wallets require trading state")
	}
	account := deps.DefaultAccount
	if account == "" {
		account = "default"
	}
	wallet := deps.Trading.Wallet(account)
	wallet.bindRuntimeDeps(deps)
	var amounts map[string]float64
	if deps.Config != nil {
		if cfg := deps.Config.View(); cfg != nil {
			amounts = cfg.WalletAmounts
		}
	}
	updates := make(map[string]float64)
	if len(symbols) == 0 {
		updates = maps.Clone(amounts)
	} else {
		for _, symbol := range symbols {
			if amount, ok := amounts[symbol]; ok {
				updates[symbol] = amount
			}
		}
	}
	wallet.SetWallets(updates)
	wallet.TryUpdateStakePctAmt()
	return wallet
}

func getWallets(account string, runtimeBound bool) *BanWallets {
	if !runtimeBound && !core.EnvReal {
		account = config.DefAcc
	}
	val, ok := accWallets[account]
	if !ok {
		val = &BanWallets{
			Items:   map[string]*ItemWallet{},
			Account: account,
		}
		accWallets[account] = val
	}
	return val
}

func GetWallets(account string) *BanWallets {
	return getWallets(account, false)
}

func getRuntimeWallets(account string) *BanWallets {
	return getWallets(account, true)
}

// bindRuntimeSymbols binds the symbol identity needed by wallet accounting to
// the same explicit Runtime as its order manager. The wallet map itself is
// still a legacy process facade and is protected by the caller's legacy gate.
func (w *BanWallets) bindRuntimeSymbols(symbols *orm.SymbolState, exchange banexg.BanExchange) {
	if w == nil {
		return
	}
	w.runtimeSymbols = symbols
	w.runtimeExg = exchange
	w.runtimeBound = true
}

// bindRuntimeDeps binds all typed state consumed by wallet accounting. The
// legacy wallet facade still owns the map for compatibility, but typed order
// flows never read process-wide core, config, exchange, or price state.
func (w *BanWallets) bindRuntimeDeps(deps RuntimeDeps) {
	if w == nil {
		return
	}
	w.runtimeSymbols = deps.Symbols
	w.runtimeExg = deps.Exchange
	w.runtimeCore = deps.Core
	w.runtimeClock = deps.Clock
	w.runtimePrices = nil
	if deps.Market != nil {
		w.runtimePrices = deps.Market.Prices
	}
	w.runtimeConfig = deps.Config
	w.runtimeAccounts = deps.AccountConfigs()
	w.runtimeAccountsMu = deps.AccountsMu
	w.runtimeBacktest = deps.Core != nil && deps.Core.BackTestMode
	w.runtimeBTLegacy = false
	w.runtimeBTStrict = false
	w.runtimeCharge = false
	w.runtimeMargin = 0.66
	if deps.Config != nil {
		if cfg := deps.Config.View(); cfg != nil {
			w.runtimeBTLegacy = cfg.BTLegacyWallet
			w.runtimeBTStrict = cfg.BTStrict
			w.runtimeCharge = cfg.ChargeOnBomb
			if cfg.MarginAddRate != 0 {
				w.runtimeMargin = cfg.MarginAddRate
			}
		}
	}
	w.runtimeBound = true
}

func (w *BanWallets) symbolByID(id int32) *orm.ExSymbol {
	if w != nil && w.runtimeBound {
		if w.runtimeSymbols == nil {
			return nil
		}
		return w.runtimeSymbols.GetSymbolByID(id)
	}
	return orm.GetSymbolByID(id)
}

func (w *BanWallets) envReal() bool {
	if w.runtimeBound {
		return w.runtimeCore != nil && w.runtimeCore.EnvReal
	}
	return core.EnvReal
}

func (w *BanWallets) stableBacktest() bool {
	if w.runtimeBound {
		return w.runtimeBacktest && (w.runtimeBTLegacy || w.runtimeBTStrict)
	}
	return stableWalletBacktest()
}

func (w *BanWallets) priceSymbolParts(symbol string) ([4]string, *errs.Error) {
	if w != nil && w.runtimeBound {
		return exg.ResolveRuntimePriceSymbol(w.runtimeExg, symbol)
	}
	return exg.ResolvePriceSymbol(exg.Default, symbol)
}

func (w *BanWallets) settlementSymbolParts(symbol string) ([4]string, *errs.Error) {
	if w.runtimeBound {
		return w.priceSymbolParts(symbol)
	}
	base, quote, settle, expiry := core.SplitSymbol(symbol)
	return [4]string{base, quote, settle, expiry}, nil
}

// Total: Available+Withdraw+Pendings+Frozens+[UnrealizedPOL]
func (iw *ItemWallet) Total(withUpol bool) float64 {
	sumVal := iw.Used()
	iw.lock.Lock()
	sumVal += iw.Available + iw.Withdraw
	if withUpol {
		sumVal += iw.UnrealizedPOL
	}
	iw.lock.Unlock()
	return sumVal
}

func (iw *ItemWallet) Used() float64 {
	iw.lock.Lock()
	sumVal := float64(0)
	// Keep the "*" fast path; historical compatibility sorts only keyed balances.
	if allVal, ok := iw.Pendings["*"]; ok {
		sumVal += allVal
	} else {
		sumVal += sumWalletMapCached(iw.Pendings, &iw.pendKeys)
	}
	if allVal, ok := iw.Frozens["*"]; ok {
		sumVal += allVal
	} else {
		sumVal += sumWalletMapCached(iw.Frozens, &iw.frozKeys)
	}
	iw.lock.Unlock()
	return sumVal
}

// sumWalletMapCached adds the values in ascending key order, exactly like sumWalletMap. cache holds the sorted
// keys of the previous call: when the map still has the same key set (same length and every cached key present)
// the sort is skipped; otherwise the keys are rebuilt.
func sumWalletMapCached(values map[string]float64, cache *[]string) float64 {
	if len(values) == 0 {
		return 0
	}
	if keys := *cache; len(keys) == len(values) {
		var total float64
		ok := true
		for _, key := range keys {
			v, exists := values[key]
			if !exists {
				ok = false
				break
			}
			total += v
		}
		if ok {
			return total
		}
	}
	keys := sortedWalletKeys(values, (*cache)[:0])
	*cache = keys
	var total float64
	for _, key := range keys {
		total += values[key]
	}
	return total
}

func sumWalletMap(values map[string]float64) float64 {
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

/*
FiatValue Get the fiat currency value of this wallet 获取此钱包的法币价值
*/
func (iw *ItemWallet) FiatValue(withUpol bool) float64 {
	return iw.Total(withUpol) * com.GetPriceExp(iw.Coin, "", com.Day10MSecs) // 10天内价格均可
}

/*
SetMargin
Set margin occupancy. Take priority from unrealized pol used upol. When insufficient, it will be taken from the balance. Released to balance when exceeded
设置保证金占用。优先从unrealized_pol-used_upol中取。不足时从余额中取。

	超出时释放到余额
*/
func (iw *ItemWallet) SetMargin(odKey string, amount float64) *errs.Error {
	if iw.setMargin(odKey, amount) {
		return nil
	}
	return errs.NewMsg(core.ErrLowFunds, "%s Insufficient, frozen require: %s, %s",
		iw.Coin, fmt.Sprintf("%.5f", iw.lastMarginNeed), odKey)
}

// setMargin is SetMargin without building the error (whose stack capture is costly when every order of a bar
// fails the top-up). It reports false when the balance is insufficient; lastMarginNeed then holds the missing amount.
func (iw *ItemWallet) setMargin(odKey string, amount float64) bool {
	// Extract the old margin occupation value
	// 提取旧保证金占用值
	iw.lock.Lock()
	oldAmt, exists := iw.Frozens[odKey]
	if !exists {
		oldAmt = 0
	}

	avaUpol := iw.UnrealizedPOL - iw.UsedUPol
	upolCost := 0.0

	if avaUpol > 0 {
		// Priority use of unavailable unrealized profit and loss balance
		// 优先使用可用的未实现盈亏余额
		iw.UsedUPol += amount
		if iw.UsedUPol <= iw.UnrealizedPOL {
			// Not achieved enough profit and loss, no need to freeze
			// 未实现盈亏足够，无需冻结
			if _, exists := iw.Frozens[odKey]; exists {
				delete(iw.Frozens, odKey)
			}
			upolCost = amount
			amount = 0
		} else {
			//Not achieved insufficient profit and loss, the update needs to be occupied
			//未实现盈亏不足，更新还需占用的
			newAmount := iw.UsedUPol - iw.UnrealizedPOL
			upolCost = amount - newAmount
			amount = newAmount
			iw.UsedUPol = iw.UnrealizedPOL
		}
	}

	addVal := amount - oldAmt
	if addVal <= 0 {
		//The existing margin exceeds the required value, released to the balance
		//已有保证金超过要求值，释放到余额
		iw.Available -= addVal
	} else {
		//There is insufficient security deposit and it will be deducted from the balance.
		//已有保证金不足，从余额中扣除
		if iw.Available < addVal {
			//Insufficient balance
			//余额不足
			iw.UsedUPol -= upolCost
			iw.lastMarginNeed = addVal
			iw.lock.Unlock()
			return false
		}
		iw.Available -= addVal
	}
	iw.Frozens[odKey] = amount
	iw.lock.Unlock()

	return true
}

func (iw *ItemWallet) Reset() {
	iw.lock.Lock()
	iw.Available = 0
	iw.UnrealizedPOL = 0
	iw.UsedUPol = 0
	iw.Frozens = make(map[string]float64)
	iw.Pendings = make(map[string]float64)
	iw.lock.Unlock()
}

func (w *BanWallets) SetWallets(data map[string]float64) {
	var initFiat float64
	for k, v := range data {
		item, ok := w.Items[k]
		if !ok {
			item = &ItemWallet{
				Coin:     k,
				Pendings: make(map[string]float64),
				Frozens:  make(map[string]float64),
			}
			w.Items[k] = item
		} else {
			item.Reset()
		}
		item.lock.Lock()
		item.Available = v
		item.lock.Unlock()
		if v > 0 && core.IsFiat(k) && !strings.Contains(k, "/") {
			initFiat += v
		}
	}
	w.peakMu.Lock()
	w.peakEquity = initFiat
	w.peakMu.Unlock()
}

func (w *BanWallets) DumpAvas() map[string]float64 {
	res := make(map[string]float64)
	for k, v := range w.Items {
		res[k] = v.Available
	}
	return res
}

func (w *BanWallets) Get(code string) *ItemWallet {
	wallet, ok := w.Items[code]
	if !ok {
		wallet = &ItemWallet{
			Coin:     code,
			Pendings: make(map[string]float64),
			Frozens:  make(map[string]float64),
		}
		w.Items[code] = wallet
	}
	return wallet
}

/*
CostAva
Deducted from the available balance of a certain coin and added to pending, used only for backtesting
从某个币的可用余额中扣除，添加到pending中，仅用于回测
negative : Whether to allow negative balances (used for short orders) 是否允许负数余额（空单用到）
minRate: Minimum order opening ratio 最小开单倍率
return: Actual amount deducted, errs.Error
*/
func (w *BanWallets) CostAva(odKey string, symbol string, amount float64, negative bool, minRate float64) (float64, *errs.Error) {
	wallet := w.Get(symbol)
	wallet.lock.Lock()
	srcAmount := wallet.Available
	if minRate == 0 {
		if w.runtimeBound {
			minRate = 0.5
			if w.runtimeConfig != nil && w.runtimeConfig.View().MinOpenRate != 0 {
				minRate = w.runtimeConfig.View().MinOpenRate
			}
		} else {
			minRate = config.MinOpenRate
		}
	}
	var realCost float64
	if srcAmount >= amount || negative {
		//If the balance is sufficient, or negative amounts are allowed, they will be deducted directly.
		//余额充足，或允许负数，直接扣除
		realCost = amount
	} else if srcAmount/amount > minRate {
		//The difference is within the approximate allowable range, minus the actual value
		//差额在近似允许范围内，扣除实际值
		realCost = srcAmount
	} else {
		wallet.lock.Unlock()
		return 0, errs.NewMsg(core.ErrLowFunds, "wallet %s balance %.5f < %.5f", symbol, srcAmount, amount)
	}
	w.runtimeCore.Log().Debug("CostAva wallet", zap.String("key", odKey), zap.String("coin", symbol),
		zap.Float64("ava", wallet.Available), zap.Float64("cost", realCost))
	wallet.Available -= realCost
	wallet.Pendings[odKey] = realCost
	wallet.lock.Unlock()
	return realCost, nil
}

func (w *BanWallets) availableOf(code string) float64 {
	wallet := w.Get(code)
	wallet.lock.Lock()
	defer wallet.lock.Unlock()
	return wallet.Available
}

/*
CostFrozen
This method is not used for contracts
Deduct from frozen, if not enough, deduct the remainder from available
After deduction, add to pending

	此方法不用于合约
	从frozen中扣除，如果不够，从available扣除剩余部分
	扣除后，添加到pending中
*/
func (w *BanWallets) CostFrozen(odKey string, symbol string, amount float64) float64 {
	wallet, ok := w.Items[symbol]
	if !ok {
		return 0
	}

	wallet.lock.Lock()
	frozenAmt, ok := wallet.Frozens[odKey]
	if ok {
		delete(wallet.Frozens, odKey)
	} else {
		frozenAmt = 0
	}

	w.runtimeCore.Log().Debug("CostFrozen wallet", zap.String("key", odKey), zap.String("coin", symbol),
		zap.Float64("ava", wallet.Available), zap.Float64("add", frozenAmt-amount))
	// Return the remaining portion of the freeze to available, either positive or negative.
	// 将冻结的剩余部分归还到available，正负都有可能
	wallet.Available += frozenAmt - amount

	realCost := amount
	if wallet.Available < 0 {
		realCost += wallet.Available
		wallet.Available = 0
	}

	if wallet.Pendings == nil {
		wallet.Pendings = make(map[string]float64)
	}
	wallet.Pendings[odKey] = realCost
	wallet.lock.Unlock()

	return realCost
}

/*
ConfirmPending
Confirm deduction from src and add to tgt's balance
从src中确认扣除，添加到tgt的余额中
*/
func (w *BanWallets) ConfirmPending(odKey string, srcKey string, srcAmount float64, tgtKey string, tgtAmount float64, toFrozen bool) bool {
	src, srcExists := w.Items[srcKey]
	if !srcExists {
		return false
	}

	tgt := w.Get(tgtKey)

	src.lock.Lock()
	pendingAmt, ok := src.Pendings[odKey]
	if !ok {
		src.lock.Unlock()
		return false
	}

	leftPending := pendingAmt - srcAmount
	delete(src.Pendings, odKey)

	w.runtimeCore.Log().Debug("ConfirmPending wallet", zap.String("key", odKey), zap.String("from", srcKey),
		zap.Float64("ava", src.Available), zap.Float64("leftPend", leftPending))
	// The remaining pending amount is returned to available (positive or negative)
	src.Available += leftPending // 剩余的 pending 金额归还到 available（正负都可能）
	src.lock.Unlock()

	tgt.lock.Lock()
	if toFrozen {
		tgt.Frozens[odKey] = tgtAmount
	} else {
		tgt.Available += tgtAmount
	}
	tgt.lock.Unlock()
	return true
}

/*
Cancel
Unlock the quantity of currency (frozens/pendings) and add it to available again
取消对币种的数量锁定(frozens/pendings)，重新加到available上
*/
func (w *BanWallets) Cancel(odKey string, symbol string, addAmount float64, fromPending bool) {
	wallet, ok := w.Items[symbol]
	if !ok {
		return
	}

	var srcMap map[string]float64
	if fromPending {
		srcMap = wallet.Pendings
	} else {
		srcMap = wallet.Frozens
	}

	wallet.lock.Lock()
	srcAmount, exists := srcMap[odKey]
	if exists {
		delete(srcMap, odKey)
	}
	srcAmount += addAmount

	tag := "frozen"
	if fromPending {
		tag = "pending"
	}
	wallet.Available += srcAmount
	wallet.lock.Unlock()
	w.runtimeCore.Log().Debug("cancel to ava", zap.String("tag", tag), zap.Float64("srcAmt", srcAmount),
		zap.String("od", odKey), zap.String("coin", symbol), zap.Float64("ava", wallet.Available))
}

/*
EnterOd
Both real offer and simulation are executed, which can prevent excessive consumption during real offer.

If the balance is insufficient, an exception will be issued
Need to call confirm_od_enter to confirm. You can also call cancel to cancel
实盘和模拟都执行，实盘时可防止过度消费

	如果余额不足，会发出异常
	需要调用confirm_od_enter确认。也可调用cancel取消
*/
func (w *BanWallets) EnterOd(od *ormo.InOutOrder) (float64, *errs.Error) {
	odKey := od.Key()
	exs := w.symbolByID(int32(od.Sid))
	if exs == nil {
		return 0, errs.NewMsg(core.ErrRunTime, "EnterOd invalid sid of order %s: %v", odKey, od.Sid)
	}
	var legalCost float64

	if od.Enter.Amount != 0 {
		price := od.Enter.Average
		if price == 0 {
			var liveMode bool
			if w.runtimeBound {
				liveMode = w.runtimeCore != nil && w.runtimeCore.LiveMode
			} else {
				liveMode = core.LiveMode
			}
			if liveMode {
				var err *errs.Error
				if w.runtimeBound {
					if w.markPrice(od.Symbol) <= 0 {
						err = w.runtimePrices.RefreshLatestPriceAt(w.runtimeClock.TimeMS(), w.runtimeExg, od.Symbol)
					}
				} else {
					err = com.EnsureLatestPrice(od.Symbol)
				}
				if err != nil {
					return 0, err
				}
			}
			var curPrice float64
			if w.runtimeBound {
				curPrice = w.runtimePrices.GetPriceSafeExpAt(w.runtimeClock.TimeMS(), od.Symbol, od.Enter.Side, com.PriceExpireMS)
			} else {
				curPrice = com.GetPriceSafe(od.Symbol, od.Enter.Side)
			}
			if curPrice < 0 {
				return 0, errs.NewMsg(errs.CodeRunTime, "no valid price: %v", od.Symbol)
			}
			price = curPrice
		}
		legalCost = od.Enter.Amount * price
	} else {
		legalCost = od.GetInfoFloat64(ormo.OdInfoLegalCost)
	}

	isFuture := banexg.IsContract(exs.Market)
	var quoteCost, quoteMargin float64
	var err *errs.Error

	parts, parseErr := w.priceSymbolParts(exs.Symbol)
	if parseErr != nil {
		return 0, parseErr
	}
	baseCode, quoteCode := parts[0], parts[1]
	if isFuture || !od.Short {
		// Futures contract, spot long order lock quote
		// 期货合约，现货多单锁定quote
		if legalCost < core.MinStakeAmount {
			w.runtimeCore.Log().Warn(fmt.Sprintf("cost should >= %v, cur: %.2f, order: %v", core.MinStakeAmount, legalCost, od.Key()))
		}

		if isFuture {
			//Futures contract, nominal value = margin * leverage
			//期货合约，名义价值=保证金*杠杆
			legalCost /= od.Leverage
		}

		wantCost := w.GetAmountByLegal(quoteCode, legalCost)
		available := w.availableOf(quoteCode)
		quoteCost, err = w.CostAva(odKey, quoteCode, wantCost, false, 0)

		if err != nil {
			if err.Code == core.ErrLowFunds {
				w.recordFundShortage(FundShortageEvent{Kind: FundShortEntryReject, Order: odKey, Coin: quoteCode,
					Required: wantCost, Available: available})
			}
			return 0, err
		}
		if quoteCost < wantCost {
			w.recordFundShortage(FundShortageEvent{Kind: FundShortEntryReduced, Order: odKey, Coin: quoteCode,
				Required: wantCost, Available: available})
		}

		// Calculate nominal quantity
		// 计算名义数量
		quoteMargin = quoteCost
		if isFuture {
			quoteMargin *= od.Leverage
		}

		od.QuoteCost, err = exg.PrecCost(w.runtimeExg, od.Symbol, quoteMargin)
		if err != nil {
			return 0, err
		}
	} else {
		// Spot short order, lock base, allow amount to be negative
		// 现货空单，锁定base，允许金额为负
		baseCost := w.GetAmountByLegal(baseCode, legalCost)
		baseCost, err = w.CostAva(odKey, baseCode, baseCost, true, 0)
		if err != nil {
			return 0, err
		}
		od.Enter.Amount = baseCost
	}

	return legalCost, nil
}

func (w *BanWallets) ConfirmOdEnter(od *ormo.InOutOrder, enterPrice float64) {
	if w.envReal() {
		return
	}
	exs := w.symbolByID(int32(od.Sid))
	if exs == nil {
		panic(fmt.Sprintf("EnterOd invalid sid of order: %v", od.Sid))
	}
	subOd := od.Enter
	quoteAmount := enterPrice * subOd.Amount
	curFee := subOd.FeeQuote

	parts, err := w.settlementSymbolParts(exs.Symbol)
	if err != nil {
		w.runtimeCore.Log().Error("resolve wallet symbol", zap.Error(err))
		return
	}
	baseCode, quoteCode := parts[0], parts[1]
	if banexg.IsContract(exs.Market) {
		// Futures contracts only lock the fixed currency and do not involve the increase of base currency.
		// 期货合约，只锁定定价币，不涉及base币的增加
		quoteAmount /= od.Leverage
		gotAmt := quoteAmount - curFee
		w.ConfirmPending(od.Key(), quoteCode, quoteAmount, quoteCode, gotAmt, true)
	} else if od.Short {
		// Sold in stock, handling fee deducted
		// 现货卖，手续费扣U
		gotAmt := quoteAmount - curFee
		w.ConfirmPending(od.Key(), baseCode, subOd.Amount, quoteCode, gotAmt, true)
	} else {
		// Buy in spot, handling fee will be deducted
		// 现货买，手续费扣币
		baseAmt := subOd.Amount - curFee/enterPrice
		w.ConfirmPending(od.Key(), quoteCode, quoteAmount, baseCode, baseAmt, false)
	}
}
func (w *BanWallets) ExitOd(od *ormo.InOutOrder, baseAmount float64) {
	if w.envReal() {
		return
	}
	if !(baseAmount > 0) {
		return
	}
	exs := w.symbolByID(int32(od.Sid))
	if exs == nil {
		panic(fmt.Sprintf("EnterOd invalid sid of order: %v", od.Sid))
	}
	if banexg.IsContract(exs.Market) {
		// 期货合约，不涉及base币的变化。退出订单时，对锁定的定价币平仓释放
		return
	}
	parts, err := w.settlementSymbolParts(exs.Symbol)
	if err != nil {
		w.runtimeCore.Log().Error("resolve wallet symbol", zap.Error(err))
		return
	}
	baseCode, quoteCode := parts[0], parts[1]
	if od.Short {
		// Spot short orders are sold from the frozen part of the quote, calculated to the available part of the quote, and canceled from the pending unfilled part of the base.
		// 现货空单，从quote的frozen卖，计算到quote的available，从base的pending未成交部分取消
		w.Cancel(od.Key(), baseCode, 0, true)
		// There is no upfront deduction here, the price may be None
		// 这里不用预先扣除，价格可能为None
	} else {
		// For spot multiple orders, sell from the available value of the base, calculate the available value of the quote, and cancel it from the pending unfilled part of the quote.
		// 现货多单，从base的available卖，计算到quote的available，从quote的pending未成交部分取消
		wallet := w.Get(baseCode)
		if wallet.Available <= 0 {
			w.Cancel(od.Key(), quoteCode, 0, true)
			return
		}

		if wallet.Available > 0 && wallet.Available < baseAmount || math.Abs(wallet.Available/baseAmount-1) <= 0.01 {
			baseAmount = wallet.Available
			// Cancel the pending unfulfilled part of the quote
			// 取消quote的pending未成交部分
			w.Cancel(od.Key(), quoteCode, 0, true)
		}

		if baseAmount > 0 {
			_, err := w.CostAva(od.Key(), baseCode, baseAmount, false, 0.01)
			if err != nil {
				w.runtimeCore.Log().Error("exit order fail", zap.String("od", od.Key()))
			}
		}
	}
}

func (w *BanWallets) ConfirmOdExit(od *ormo.InOutOrder, exitPrice float64) {
	if w.envReal() {
		return
	}
	exs := w.symbolByID(int32(od.Sid))
	if exs == nil {
		panic(fmt.Sprintf("EnterOd invalid sid of order: %v", od.Sid))
	}
	subOd := od.Exit
	curFee := subOd.FeeQuote
	parts, err := w.settlementSymbolParts(exs.Symbol)
	if err != nil {
		w.runtimeCore.Log().Error("resolve wallet symbol", zap.Error(err))
		return
	}
	baseCode, quoteCode := parts[0], parts[1]
	odKey := od.Key()
	if banexg.IsContract(exs.Market) {
		//Futures contracts do not involve changes in base currency. When exiting the order, the locked pricing currency will be closed and released.
		//Here profit deducts the entry and exit handling fees. The entry handling fee has been deducted previously, so the entry handling fee needs to be added here.
		//期货合约不涉及base币的变化。退出订单时，对锁定的定价币平仓释放
		//这里profit扣除了入场和出场手续费，前面入场手续费已扣过了，所以这里需要加入场手续费
		w.Cancel(odKey, quoteCode, od.Profit+od.Enter.FeeQuote, false)
	} else if od.Short {
		//For short orders, priority is given to buying from the frozen price of the quote. If it is not converted to base, it will be converted to the available price of the quote.
		//空单，优先从quote的frozen买，不兑换为base，再换算为quote的avaiable
		orgAmount := od.Enter.Filled
		if orgAmount > 0 {
			//Execute quote purchase and neutralize base's debt
			//执行quote买入，中和base的欠债
			w.CostFrozen(odKey, quoteCode, orgAmount*exitPrice)
		}
		if exitPrice < od.Enter.Price {
			//For a short order, the exit price is lower than the entry price, there is a profit, and the frozen profit is made available.
			//空单，出场价低于入场价，有利润，将冻结的利润置为available
			w.Cancel(odKey, quoteCode, 0, false)
		}
		quoteAmount := exitPrice*orgAmount + curFee
		w.ConfirmPending(odKey, quoteCode, quoteAmount, baseCode, orgAmount, false)
	} else {
		//For long orders, sell from the base's availability and exchange it for the quote's availability.
		//多单，从base的avaiable卖，兑换为quote的available
		baseAmount := subOd.Amount
		// Entry fees may have been charged in base, so ExitOd can only lock the
		// net amount actually received. Settle the pending amount instead of
		// creating a negative base balance and crediting proceeds for unsold dust.
		if baseWallet, ok := w.Items[baseCode]; ok {
			baseWallet.lock.Lock()
			if pendingAmount, exists := baseWallet.Pendings[odKey]; exists && pendingAmount > 0 {
				baseAmount = pendingAmount
			}
			baseWallet.lock.Unlock()
		}
		quoteAmount := exitPrice*baseAmount - curFee
		w.ConfirmPending(odKey, baseCode, baseAmount, quoteCode, quoteAmount, false)
	}
}
func (w *BanWallets) CutPart(srcKey string, tgtKey string, symbol string, rate float64) {
	item, exists := w.Items[symbol]
	if !exists {
		return
	}

	item.lock.Lock()
	if value, ok := item.Pendings[srcKey]; ok {
		cutAmt := value * rate
		item.Pendings[tgtKey] += cutAmt
		item.Pendings[srcKey] -= cutAmt
	}

	if value, ok := item.Frozens[srcKey]; ok {
		cutAmt := value * rate
		item.Frozens[tgtKey] += cutAmt
		item.Frozens[srcKey] -= cutAmt
	}
	item.lock.Unlock()
}

/*
UpdateOds
Update order. Currently only for futures contract orders, the margin ratio of contract orders needs to be updated.

Incoming orders must be for the same fixed currency.
Margin ratio: (position notional value * maintenance margin ratio - maintenance margin quick calculation) / (wallet balance + unrealized profit and loss)
Wallet balance = initial net transfer balance (including initial margin) + realized profit and loss + net funding fee - handling fee
更新订单。目前只针对期货合约订单，需要更新合约订单的保证金比率。

	传入的订单必然都是同一个定价币的订单
	保证金比率： (仓位名义价值 * 维持保证金率 - 维持保证金速算数) / (钱包余额 + 未实现盈亏)
	钱包余额 = 初始净划入余额（含初始保证金） + 已实现盈亏 + 净资金费用 - 手续费
*/
func (w *BanWallets) UpdateOds(odList []*ormo.InOutOrder, currency string) *errs.Error {
	if len(odList) == 0 {
		for _, item := range w.Items {
			item.lock.Lock()
			item.UnrealizedPOL = 0
			item.UsedUPol = 0
			item.lock.Unlock()
		}
		return nil
	}
	return w.withWalletOrderView(odList, func(view []*ormo.InOutOrder) *errs.Error {
		return w.updateOdsView(view, currency)
	})
}

func (w *BanWallets) updateOdsView(odList []*ormo.InOutOrder, currency string) *errs.Error {
	// All orders are for the same pricing coin, get the wallet of this coin in advance
	// 所有订单都是同一个定价币，提前获取此币的钱包
	wallet := w.Get(currency)

	// Calculate whether to liquidate your position
	// 计算是否爆仓
	var totProfit float64
	for _, od := range odList {
		totProfit += od.Profit
	}
	wallet.lock.Lock()
	wallet.UnrealizedPOL = totProfit
	wallet.UsedUPol = 0
	wallet.lock.Unlock()
	if totProfit < 0 {
		if execution.LiquidationBreached(totProfit, wallet.Total(false)) {
			// The total loss exceeds the total assets and the position is liquidated.
			// 总亏损超过总资产，爆仓
			// Backtests without recharge settle frozen margin during normal cleanup.
			var backtest, chargeOnBomb bool
			if w.runtimeBound {
				backtest = w.runtimeBacktest
				chargeOnBomb = w.runtimeCharge
			} else {
				backtest = core.BackTestMode
				chargeOnBomb = config.ChargeOnBomb
			}
			if !backtest || chargeOnBomb {
				wallet.Reset()
			}
			return errs.NewMsg(core.ErrLiquidation, "Account Wallet Liquidation")
		}
	}

	var exchange banexg.BanExchange
	var marginAddRate float64
	if w.runtimeBound {
		exchange = w.runtimeExg
		marginAddRate = w.runtimeMargin
	} else {
		exchange = exg.Default
		marginAddRate = config.MarginAddRate
	}
	for _, od := range odList {
		if od.Enter == nil || od.Enter.Filled == 0 {
			continue
		}
		curPrice := w.markPrice(od.Symbol)
		if curPrice == -1 {
			continue
		}
		// Calculate nominal value
		// 计算名义价值
		quoteValue := od.Enter.Filled * curPrice
		// Calculate current required margin
		// 计算当前所需保证金
		curMargin := quoteValue / od.Leverage
		// Determine whether the price trend and order opening direction are the same
		// 判断价格走势和开单方向是否相同
		odDirt := 1.0
		if od.Short {
			odDirt = -1.0
		}
		odKey := od.Key()
		isGood := (curPrice - od.Enter.Average) * odDirt
		if isGood < 0 && od.Profit < 0 {
			// Generally speaking, when isGood < 0, od.Profit should be < 0, but sometimes the price is updated and the order profit has not been updated, causing od.Profit > 0.
			// If the price trend is different and a loss occurs, determine whether to automatically replenish the margin.
			// Calculate maintenance margin
			// 一般来说isGood < 0时应该od.Profit < 0，但有时候价格更新了，订单利润尚未更新导致od.Profit > 0
			// 价格走势不同，产生亏损，判断是否自动补充保证金
			// 计算维持保证金
			if exchange == nil {
				return errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required to update wallet orders")
			}
			minMargin, err := exchange.CalcMaintMargin(od.Symbol, quoteValue) // 要求的最低保证金
			if err != nil {
				return err
			}
			// When the loss reaches the initial margin ratio, increase the margin for this order to avoid forced liquidation.
			// 当亏损达到初始保证金比例时，为此订单增加保证金避免强平
			if topped := execution.MarginWithLossTopUp(curMargin, minMargin, od.Profit, marginAddRate); topped != curMargin {
				w.runtimeCore.Log().Debug("loss addMargin", zap.Float64("lossPct", marginAddRate*100),
					zap.String("od", odKey), zap.Float64("profit", od.Profit),
					zap.Float64("margin", curMargin))
				curMargin = topped
			}
		}
		// The price trend is as expected. Margin required increases
		// 价格走势和预期相同。所需保证金增长
		if !wallet.setMargin(odKey, curMargin) {
			wallet.lock.Lock()
			available := wallet.Available + wallet.Frozens[odKey]
			wallet.lock.Unlock()
			w.recordFundShortage(FundShortageEvent{Kind: FundShortMarginTopUp, Order: odKey, Coin: currency,
				Required: curMargin, Available: available})
		}
	}
	return nil
}

func legacyWalletOrderView(orders []*ormo.InOutOrder) []*ormo.InOutOrder {
	if !core.BackTestMode || len(orders) < 2 {
		return orders
	}
	result := slices.Clone(orders)
	slices.SortFunc(result, func(a, b *ormo.InOutOrder) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return result
}

// withWalletOrderView calls fn with the same order sequence walletOrderView returns, without cloning and sorting
// when the order set did not change since the previous call.
func (w *BanWallets) withWalletOrderView(orders []*ormo.InOutOrder, fn func([]*ormo.InOutOrder) *errs.Error) *errs.Error {
	sortIt := false
	if w != nil && w.runtimeBound {
		sortIt = w.runtimeBacktest
	} else {
		sortIt = core.BackTestMode
	}
	if !sortIt || len(orders) < 2 {
		return fn(orders)
	}
	var res *errs.Error
	w.odViewCache.withSorted(orders, func(sorted []*ormo.InOutOrder) { res = fn(sorted) })
	return res
}

func (w *BanWallets) walletOrderView(orders []*ormo.InOutOrder) []*ormo.InOutOrder {
	if w != nil && w.runtimeBound {
		if !w.runtimeBacktest || len(orders) < 2 {
			return orders
		}
		result := slices.Clone(orders)
		slices.SortFunc(result, func(a, b *ormo.InOutOrder) int {
			return cmp.Compare(a.ID, b.ID)
		})
		return result
	}
	return legacyWalletOrderView(orders)
}

func walletMarkPrice(symbol string) float64 {
	return com.GetPriceSafe(symbol, "")
}

func (w *BanWallets) markPrice(symbol string) float64 {
	if w != nil && w.runtimeBound {
		if w.runtimePrices == nil {
			return -1
		}
		nowMS := w.runtimeClock.TimeMS()
		return w.runtimePrices.GetPriceSafeExpAt(nowMS, symbol, "", com.PriceExpireMS)
	}
	return walletMarkPrice(symbol)
}

// valuationPrice prices a wallet item for equity. The mark price expires 60s after the last bar, so a coin
// held across a slow timeframe (8h/1d) had no fresh price when equity was sampled and its whole holding was
// dropped from the total (equity collapsed to ~0 with 100% drawdown and a distorted UPI). Backtests (except
// legacy/strict wallet compatibility, which keeps the old behaviour) fall back to the last bar price.
func (w *BanWallets) valuationPrice(symbol string) float64 {
	price := w.markPrice(symbol)
	if price != -1 || w == nil || w.stableBacktest() {
		return price
	}
	if w.runtimeBound {
		if !w.runtimeBacktest {
			return price
		}
		return lastBarPriceOfCoin(w.runtimePrices.GetLastBarPriceAt, symbol)
	}
	if !core.BackTestMode {
		return price
	}
	return lastBarPriceOfCoin(com.GetLastBarPrice, symbol)
}

// valuationQuotes are the quote currencies tried to price a held base coin from its pair's last bar.
var valuationQuotes = []string{"USDT", "USDC", "FDUSD", "BUSD", "USD"}

// lastBarPriceOfCoin returns the last bar price of a wallet item. Bar prices are stored under the pair
// ("BNB/USDT"); the plain coin key ("BNB") is not always there, so a held base coin was never valued
// (job 16: 28k skipped valuations, equity ~0 / drawdown 100% on slow timeframes). Falls back to the
// coin's USDT-like pair (spot, then perpetual) when the plain key has no price.
func lastBarPriceOfCoin(get func(string) float64, coin string) float64 {
	if p := get(coin); p != -1 || strings.Contains(coin, "/") {
		return p
	}
	for _, q := range valuationQuotes {
		if p := get(coin + "/" + q); p > 0 {
			return p
		}
		if p := get(coin + "/" + q + ":" + q); p > 0 {
			return p
		}
	}
	return -1
}

func stableWalletBacktest() bool {
	return core.BackTestMode && (config.Data.BTLegacyWallet || config.Data.BTStrict)
}

func (w *BanWallets) GetAmountByLegal(symbol string, legalCost float64) float64 {
	if w.runtimeBound {
		return legalCost / w.markPrice(symbol)
	}
	return legalCost / com.GetPrice(symbol, "")
}

type LegalValueKind uint8

const (
	LegalValueAvailable LegalValueKind = iota
	LegalValueTotal
	LegalValueUnrealizedPOL
	LegalValueWithdraw
)

func (w *BanWallets) calcLegal(kind LegalValueKind, symbols []string, withUPol bool) ([]float64, []string, []float64) {
	var data map[string]*ItemWallet
	if len(symbols) > 0 {
		data = make(map[string]*ItemWallet)
		for _, sym := range symbols {
			if item, ok := w.Items[sym]; ok {
				data[sym] = item
			}
		}
	} else {
		data = w.Items
	}

	amounts := make([]float64, 0)
	coins := make([]string, 0)
	prices := make([]float64, 0)
	var skips []string

	keys := maps.Keys(data)
	if w.stableBacktest() {
		keys = slices.Values(slices.Sorted(keys))
	}
	for key := range keys {
		item := data[key]
		price := w.valuationPrice(key)
		if price == -1 {
			skips = append(skips, key)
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
		default:
			continue
		}
		amounts = append(amounts, amount*price)
		coins = append(coins, key)
		prices = append(prices, price)
	}
	if len(skips) > 0 {
		// A coin without a fresh price is normal (pair not loaded / no recent bar), and
		// calcLegal runs several times per bar: log each coin once at Info, rest at Debug.
		var fresh []string
		for _, sym := range skips {
			if _, loaded := w.skipWarned.LoadOrStore(sym, struct{}{}); !loaded {
				fresh = append(fresh, sym)
			}
		}
		if len(fresh) > 0 {
			w.runtimeCore.Log().Info("skip pairs in wallet.calcLegal (first time, later repeats at debug level)",
				zap.Int("num", len(fresh)), zap.String("pairs", strings.Join(fresh, ",")))
		} else {
			w.runtimeCore.Log().Debug("skip pairs in wallet.calcLegal", zap.Int("num", len(skips)),
				zap.String("pairs", strings.Join(skips, ",")))
		}
	}

	return amounts, coins, prices
}

func (w *BanWallets) LegalValue(kind LegalValueKind, symbols []string, withUPol bool) float64 {
	amounts, _, _ := w.calcLegal(kind, symbols, withUPol)
	total := 0.0
	for _, amt := range amounts {
		total += amt
	}
	return total
}

func (w *BanWallets) AvaLegal(symbols []string) float64 {
	return w.LegalValue(LegalValueAvailable, symbols, false)
}

func (w *BanWallets) TotalLegal(symbols []string, withUPol bool) float64 {
	return w.LegalValue(LegalValueTotal, symbols, withUPol)
}

// EquityWithOrders is the account value now: the balance (Available + Withdraw + frozen margin, legal value) plus the
// unrealized profit of the given open orders summed from the orders themselves. Unlike TotalLegal(nil, true) it does not
// use the cached ItemWallet.UnrealizedPOL, which is only refreshed by UpdateOds and keeps the profit of orders that were
// closed afterwards (their realized result is already in the balance, so the cached value counts it twice).
// Orders are in the pricing (stake) currency; the sum order is stable (by order ID) like UpdateOds.
// Only contract markets add the orders' profit: a contract position freezes margin and leaves no base coin in the wallet.
// A spot holding is a base coin in the wallet that TotalLegal already values at the market price, so its unrealized
// profit is inside the balance and adding it again would count it twice.
func (w *BanWallets) EquityWithOrders(orders []*ormo.InOutOrder) float64 {
	equity := w.TotalLegal(nil, false)
	if !w.contractMarket() {
		return equity
	}
	var scratch [32]*ormo.InOutOrder
	live := scratch[:0]
	if len(orders) > len(scratch) {
		live = make([]*ormo.InOutOrder, 0, len(orders))
	}
	for _, od := range orders {
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			live = append(live, od)
		}
	}
	w.odEquityCache.withSorted(live, func(sorted []*ormo.InOutOrder) {
		for _, od := range sorted {
			equity += od.Profit
		}
	})
	return equity
}

// contractMarket reports whether the wallets belong to a linear/inverse/option market.
func (w *BanWallets) contractMarket() bool {
	if w.runtimeBound {
		return w.runtimeCore != nil && banexg.IsContract(w.runtimeCore.Market)
	}
	return core.IsContract
}

func (w *BanWallets) UnrealizedPOLLegal(symbols []string) float64 {
	return w.LegalValue(LegalValueUnrealizedPOL, symbols, false)
}

func (w *BanWallets) GetWithdrawLegal(symbols []string) float64 {
	return w.LegalValue(LegalValueWithdraw, symbols, false)
}

/*
WithdrawLegal
Withdraw cash from the balance, thereby prohibiting a portion of the money from being billed.
从余额提现，从而禁止一部分钱开单。
*/
func (w *BanWallets) WithdrawLegal(amount float64, symbols []string) {
	amounts, coins, prices := w.calcLegal(LegalValueAvailable, symbols, false)
	total := 0.0
	for _, amt := range amounts {
		total += amt
	}

	drawAmts := make([]float64, len(amounts))
	for i, amt := range amounts {
		drawAmts[i] = (amt / total) * amount / prices[i]
	}

	for i, drawAmt := range drawAmts {
		item := w.Items[coins[i]]
		item.lock.Lock()
		drawAmt = min(drawAmt, item.Available)
		item.Withdraw += drawAmt
		item.Available -= drawAmt
		item.lock.Unlock()
	}
}

/*
FiatValue
Returns the value of the given currency against fiat currency. Returns all currencies if empty
返回给定币种的对法币价值。为空时返回所有币种
*/
func (w *BanWallets) FiatValue(withUpol bool, symbols ...string) float64 {
	if len(symbols) == 0 {
		if w.stableBacktest() {
			symbols = slices.Sorted(maps.Keys(w.Items))
		} else {
			for symbol := range w.Items {
				symbols = append(symbols, symbol)
			}
		}
	}

	var totalVal float64
	for _, symbol := range symbols {
		item, exists := w.Items[symbol]
		if !exists {
			continue
		}
		if w.runtimeBound {
			totalVal += item.Total(withUpol) * w.runtimePrices.GetPriceSafeExpAt(w.runtimeClock.TimeMS(), symbol, "", com.Day10MSecs)
		} else {
			totalVal += item.FiatValue(withUpol)
		}
	}

	return totalVal
}

/*
TryUpdateStakePctAmt
Update single billing amount
Backtesting mode should call this method when the order is closed
更新单笔开单金额
回测模式应在订单平仓时调用此方法
*/
func (w *BanWallets) TryUpdateStakePctAmt() {
	if w != nil && w.runtimeBound {
		cfg := (*config.Config)(nil)
		if w.runtimeConfig != nil {
			cfg = w.runtimeConfig.View()
		}
		if cfg == nil || cfg.StakePct <= 0 {
			return
		}
		rawLegal := w.TotalLegal(nil, true)
		legalValue := rawLegal
		isContract := w.runtimeCore != nil && banexg.IsContract(w.runtimeCore.Market)
		if isContract && cfg.Leverage > 1 {
			legalValue *= cfg.Leverage
		}
		pctAmt := math.Round(legalValue*cfg.StakePct/1000) * 10
		if w.runtimeAccountsMu != nil {
			w.runtimeAccountsMu.Lock()
			defer w.runtimeAccountsMu.Unlock()
		}
		acc := w.runtimeAccounts[w.Account]
		if acc == nil {
			return
		}
		if acc.StakePctAmt == 0 {
			w.runtimeCore.Log().Debug("set runtime StakePctAmt by stake_pct", zap.Float64("totalLegal", rawLegal),
				zap.Float64("amount", pctAmt))
			acc.StakePctAmt = pctAmt
		} else if math.Abs(pctAmt/acc.StakePctAmt-1) >= 0.2 {
			dateMS := w.runtimeClock.TimeMS()
			w.runtimeCore.Log().Debug("runtime stake amount changed by stake_pct", zap.Time("d", time.UnixMilli(dateMS)),
				zap.Float64("old", acc.StakePctAmt), zap.Float64("new", pctAmt))
			acc.StakePctAmt = pctAmt
		}
		return
	}
	if config.StakePct > 0 {
		acc, ok := config.Accounts[w.Account]
		if ok {
			rawLegal := w.TotalLegal(nil, true)
			legalValue := rawLegal
			if banexg.IsContract(core.Market) && config.Leverage > 1 {
				// 对于合约市场，百分比开单应基于带杠杆的名义资产价值
				legalValue *= config.Leverage
			}
			// Round to the nearest tenth place
			// 四舍五入到十位
			pctAmt := math.Round(legalValue*config.StakePct/1000) * 10
			if acc.StakePctAmt == 0 {
				w.runtimeCore.Log().Debug("set StakePctAmt by stake_pct", zap.Float64("totalLegal", rawLegal),
					zap.Float64("amount", pctAmt))
				acc.StakePctAmt = pctAmt
			} else if math.Abs(pctAmt/acc.StakePctAmt-1) >= 0.2 {
				// Update only if total assets change by more than 20%
				// 总资产变化超过20%才更新
				w.runtimeCore.Log().Debug("stake amount changed by stake_pct", zap.Time("d", time.UnixMilli(btime.TimeMS())),
					zap.Float64("old", acc.StakePctAmt), zap.Float64("new", pctAmt))
				acc.StakePctAmt = pctAmt
			}
		}
	}
}

func EnsurePricesLoaded() {
	_, err := com.GetBookTickers()
	if err != nil {
		log.Error("load ticker prices fail", zap.Error(err))
	}
}

func UpdateWalletByBalances(wallets *BanWallets, item *banexg.Balances) {
	if wallets == nil || item == nil {
		return
	}
	if !wallets.runtimeBound {
		EnsurePricesLoaded()
	}
	var items []*banexg.Asset
	var skips []string
	dashboard := dashboardStreamFor(wallets.runtimeCore, wallets.Account)
	changed := false
	for coin, it := range item.Assets {
		if it.Total == 0 {
			continue
		}
		record, ok := wallets.Items[coin]
		if ok {
			record.lock.Lock()
			changed = changed || dashboard != nil && (record.Available != it.Free || record.UnrealizedPOL != it.UPol)
			record.Available = it.Free
			record.UnrealizedPOL = it.UPol
			record.lock.Unlock()
		} else {
			changed = dashboard != nil
			record = &ItemWallet{
				Coin:          coin,
				Available:     it.Free,
				UnrealizedPOL: it.UPol,
				Pendings:      make(map[string]float64),
				Frozens:       make(map[string]float64),
			}
			wallets.Items[coin] = record
		}
		record.lock.Lock()
		var isContract bool
		if wallets.runtimeBound {
			isContract = wallets.runtimeCore != nil && banexg.IsContract(wallets.runtimeCore.Market)
		} else {
			isContract = core.IsContract
		}
		if isContract {
			changed = changed || dashboard != nil && (record.Pendings["*"] != it.Used || record.Frozens["*"] != 0)
			record.Pendings["*"] = it.Used
			record.Frozens["*"] = 0
		} else {
			changed = changed || dashboard != nil && (record.Pendings["*"] != 0 || record.Frozens["*"] != it.Used)
			record.Pendings["*"] = 0
			record.Frozens["*"] = it.Used
		}
		record.lock.Unlock()
		coinPrice := wallets.markPrice(coin)
		if coinPrice == -1 {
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
		dashboard.publish(DashboardChange{Balance: true}, "")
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
// point so callers cannot accidentally re-enter the legacy facade.
func UpdateWalletByBalancesWithRuntime(wallets *BanWallets, item *banexg.Balances) {
	if wallets == nil || !wallets.runtimeBound {
		return
	}
	UpdateWalletByBalances(wallets, item)
}

// LastSyncMS returns the wall-clock time of the last successful balance fetch, 0 if never.
func (w *BanWallets) LastSyncMS() int64 {
	if w == nil {
		return 0
	}
	return w.syncMS.Load()
}

func (w *BanWallets) balanceExchange() banexg.BanExchange {
	if w.runtimeBound {
		return w.runtimeExg
	}
	return exg.Default
}

// SyncBalancesWith fetches balances from the given exchange (the wallet's bound
// exchange if nil), applies them to the wallet and records the sync time.
func (w *BanWallets) SyncBalancesWith(exchange banexg.BanExchange) (*banexg.Balances, *errs.Error) {
	if w == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "wallet is required")
	}
	w.syncLock.Lock()
	defer w.syncLock.Unlock()
	return w.syncBalancesLocked(exchange)
}

func (w *BanWallets) syncBalancesLocked(exchange banexg.BanExchange) (*banexg.Balances, *errs.Error) {
	if exchange == nil {
		exchange = w.balanceExchange()
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "exchange is required to sync wallet %s", w.Account)
	}
	rsp, err := exchange.FetchBalance(map[string]interface{}{
		banexg.ParamAccount: w.Account,
	})
	if err != nil {
		return nil, err
	}
	UpdateWalletByBalances(w, rsp)
	w.syncMS.Store(time.Now().UnixMilli())
	return rsp, nil
}

// RefreshIfStale fetches balances from the exchange when the last successful fetch
// is older than maxAgeMS (WalletStaleMS if <= 0). Concurrent callers share one fetch.
// 距上次主动拉取余额超过maxAgeMS时，自动从交易所拉取最新余额
func (w *BanWallets) RefreshIfStale(maxAgeMS int64) *errs.Error {
	if w == nil || !w.envReal() {
		return nil
	}
	return w.RefreshIfStaleWith(nil, maxAgeMS)
}

// RefreshIfStaleWith is RefreshIfStale using the given exchange (the wallet's bound
// exchange if nil). The caller is responsible for checking the environment is real.
func (w *BanWallets) RefreshIfStaleWith(exchange banexg.BanExchange, maxAgeMS int64) *errs.Error {
	if w == nil {
		return nil
	}
	if maxAgeMS <= 0 {
		maxAgeMS = WalletStaleMS
	}
	if time.Now().UnixMilli()-w.syncMS.Load() < maxAgeMS {
		return nil
	}
	w.syncLock.Lock()
	defer w.syncLock.Unlock()
	if time.Now().UnixMilli()-w.syncMS.Load() < maxAgeMS {
		return nil
	}
	if _, err := w.syncBalancesLocked(exchange); err != nil {
		return err
	}
	log.Info("refreshed stale wallet balances", zap.String("acc", w.Account))
	return nil
}
