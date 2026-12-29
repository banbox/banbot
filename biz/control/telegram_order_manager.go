package control

import (
	"fmt"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

// TelegramOrderManager 实现 notify.OrderManagerInterface 接口
type TelegramOrderManager struct {
	deps     *biz.RuntimeDeps
	commands *RemoteCommandService
}

func NewTelegramOrderManager(deps *biz.RuntimeDeps) *TelegramOrderManager {
	return &TelegramOrderManager{deps: deps, commands: NewRemoteCommandService(deps)}
}

// GetActiveOrders 获取活跃订单列表
func (m *TelegramOrderManager) GetActiveOrders(account string) ([]*notify.OrderInfo, error) {
	if m == nil || m.deps == nil || m.deps.Orders == nil || m.deps.Market == nil || m.deps.Market.Prices == nil || m.deps.Clock == nil {
		return nil, fmt.Errorf("telegram order manager requires runtime dependencies")
	}
	openOrders, lock := m.deps.Orders.GetOpenODs(account)
	m.refreshPrices(openOrders, lock)
	lock.Lock()
	defer lock.Unlock()
	result := make([]*notify.OrderInfo, 0, len(openOrders))
	for _, order := range openOrders {
		// Hub/shared runtimes keep closed (archived) projections in this registry too.
		if order.Status >= ormo.InOutStatusFullExit {
			continue
		}
		price := m.deps.Market.Prices.GetPriceSafeExpAt(m.deps.Clock.TimeMS(), int32(order.Sid), "", marketstate.PriceExpireMS)
		result = append(result, BuildTelegramOrderInfo(order, account, price))
	}
	return result, nil
}

// refreshPrices loads the current price of the open instruments of a live runtime, so that the profit shown is
// not computed from an old bar; an instrument that stays without a recent price is shown without a profit.
func (m *TelegramOrderManager) refreshPrices(openOrders map[int64]*ormo.InOutOrder, lock *deadlock.Mutex) {
	if m.deps.Core == nil || !m.deps.Core.IsLive() || m.deps.Symbols == nil {
		return
	}
	lock.Lock()
	sids := make(map[int32]bool, len(openOrders))
	for _, order := range openOrders {
		if order.Status < ormo.InOutStatusFullExit {
			sids[int32(order.Sid)] = true
		}
	}
	lock.Unlock()
	for sid := range sids {
		ins := m.deps.Symbols.BySID(sid)
		market := m.deps.MarketFor(ins)
		if ins == nil || market == nil || market.DataExchange() == nil {
			continue
		}
		if err := m.deps.Market.Prices.RefreshLatestPriceAt(m.deps.Clock.TimeMS(), market.DataExchange(), m.deps.Symbols, ins); err != nil {
			log.Warn("refresh latest price fail", zap.String("pair", ins.Symbol), zap.Error(err))
		}
	}
}

func BuildTelegramOrderInfo(order *ormo.InOutOrder, account string, currentPrice float64) *notify.OrderInfo {
	info := &notify.OrderInfo{
		ID:       order.ID,
		Symbol:   order.Symbol,
		Short:    order.Short,
		EnterTag: order.EnterTag,
		Account:  account,
	}
	if order.Enter == nil {
		return info
	}
	info.Price = order.Enter.Average
	if info.Price <= 0 {
		info.Price = order.Enter.Price
	}
	info.Amount = order.Enter.Filled
	if currentPrice <= 0 || order.Enter.Average <= 0 || order.Enter.Filled <= 0 {
		return info
	}
	order.UpdateProfits(currentPrice)
	info.Profit = order.Profit
	info.ProfitRate = order.ProfitRate
	info.ProfitValid = true
	return info
}

// CloseOrder 平仓指定订单
func (m *TelegramOrderManager) CloseOrder(account string, orderID int64) error {
	_, err := m.commands.CloseOrders(RemoteCommand{
		Source:    RemoteSourceTelegram,
		Actor:     "telegram",
		Account:   account,
		OrderID:   orderID,
		ExitTag:   "telegram_close",
		Confirmed: true,
	})
	if err != nil {
		return err
	}
	return nil
}

// CloseAllOrders 平仓所有订单
func (m *TelegramOrderManager) CloseAllOrders(account string) (int, int, error) {
	res, err := m.commands.CloseOrders(RemoteCommand{
		Source:    RemoteSourceTelegram,
		Actor:     "telegram",
		Account:   account,
		All:       true,
		ExitTag:   "telegram_close_all",
		Confirmed: true,
	})
	if err != nil {
		return 0, 0, err
	}
	return res.CloseNum, res.FailNum, nil
}

func (m *TelegramOrderManager) DisableTrading(account string, hours int) (int64, error) {
	res, err := m.commands.Run(RemoteCommand{
		Source:       RemoteSourceTelegram,
		Actor:        "telegram",
		Account:      account,
		Action:       RemoteActionTradingSwitch,
		DisableHours: hours,
	})
	if err != nil {
		return 0, err
	}
	return res.UntilMS, nil
}

// UnfreezeRisk lifts the account's risk freeze after re-verifying it against the venue.
func (m *TelegramOrderManager) UnfreezeRisk(account string) error {
	_, err := m.commands.Run(RemoteCommand{
		Source:  RemoteSourceTelegram,
		Actor:   "telegram",
		Account: account,
		Action:  RemoteActionUnfreezeRisk,
	})
	if err != nil {
		return err
	}
	return nil
}

func (m *TelegramOrderManager) EnableTrading(account string) error {
	_, err := m.commands.Run(RemoteCommand{
		Source:  RemoteSourceTelegram,
		Actor:   "telegram",
		Account: account,
		Action:  RemoteActionTradingSwitch,
		Enable:  true,
	})
	if err != nil {
		return err
	}
	return nil
}

// GetOrderStats 获取订单统计信息
func (m *TelegramOrderManager) GetOrderStats(account string) (longCount, shortCount int, err error) {
	orders, err := m.GetActiveOrders(account)
	for _, order := range orders {
		if order.Short {
			shortCount++
		} else {
			longCount++
		}
	}
	return longCount, shortCount, err
}

// refreshStaleWalletForDisplay 展示前若余额长时间未拉取，先同步最新余额
func refreshStaleWalletForDisplay(w *accountpkg.VenueBalances) {
	if err := w.RefreshIfStale(accountpkg.WalletStaleMS); err != nil {
		log.Warn("refresh stale wallet fail", zap.String("account", w.Account), zap.Error(err))
	}
}

type runtimeWalletInfoProvider struct{ state *biz.TradingState }

func (provider runtimeWalletInfoProvider) GetSummary(account string) (float64, float64, float64) {
	wallet := provider.state.Wallet(account)
	if wallet == nil {
		return 0, 0, 0
	}
	refreshStaleWalletForDisplay(wallet)
	return wallet.TotalLegal(nil, true), wallet.AvaLegal(nil), wallet.UnrealizedPOLLegal(nil)
}

// NewRuntimeWalletInfoProvider adapts the runtime wallets to the bot commands' wallet port.
func NewRuntimeWalletInfoProvider(state *biz.TradingState) notify.WalletInfoProvider {
	return runtimeWalletInfoProvider{state: state}
}
