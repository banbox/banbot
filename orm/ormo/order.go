package ormo

import (
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

const (
	iOrderFields  = "id, task_id, symbol, sid, timeframe, short, status, enter_tag, init_price, quote_cost, exit_tag, leverage, enter_at, exit_at, strategy, stg_ver, max_pft_rate, max_draw_down, profit_rate, profit, info"
	exOrderFields = "id, task_id, inout_id, symbol, enter, order_type, order_id, side, create_at, price, average, amount, filled, status, fee, fee_quote, fee_type, update_at"
)

type InOutOrder struct {
	*IOrder
	Enter      *ExOrder               `json:"enter"`
	Exit       *ExOrder               `json:"exit"`
	Info       map[string]interface{} `json:"info"`
	OCOGroup   string                 `json:"oco_group,omitempty"`
	DirtyMain  bool                   `json:"-"` // IOrder has unsaved temporary changes 有未保存的临时修改
	DirtyEnter bool                   `json:"-"` // Enter has unsaved temporary changes 有未保存的临时修改
	DirtyExit  bool                   `json:"-"` // Exit has unsaved temporary changes 有未保存的临时修改
	DirtyInfo  bool                   `json:"-"` // Info has unsaved temporary changes 有未保存的临时修改
	idKey      string                 // Key to distinguish orders 区分订单的key
	state      *OrderState            `json:"-"`
	infoHook   func(*InOutOrder, string, interface{})
	ledger     *OrderLedger // cached Info[OdInfoLedger], see Ledger
}

// BindState associates an order with the runtime-owned order registries. It
// is intentionally explicit; no implicit current-runtime lookup is used.
func (i *InOutOrder) BindState(state *OrderState) {
	if i != nil {
		i.state = state
	}
}

func (i *InOutOrder) orderState() *OrderState {
	if i != nil && i.state != nil {
		return i.state
	}
	return nil
}

func (i *InOutOrder) runtimeTimeMS() int64 {
	// An unbound order has no runtime clock; OrderState.TimeMS is nil-safe and
	// falls back to wall time.
	return i.orderState().TimeMS()
}

func (i *InOutOrder) runtimePrice(side string, expMS int64) float64 {
	if state := i.orderState(); state != nil && state.runtimePrices != nil {
		return state.runtimePrices.GetPriceSafeExpAt(i.runtimeTimeMS(), int32(i.Sid), side, expMS)
	}
	return -1
}

// runtimeExchange returns the venue whose rules, fees and order ids serve this order: the venue of the order's
// instrument (OrderState.BindVenues), else the one venue the state was bound to.
func (i *InOutOrder) runtimeExchange() banexg.Venue {
	if state := i.orderState(); state != nil {
		if state.runtimeVenues != nil {
			if exchange := state.runtimeVenues(int32(i.Sid)); exchange != nil {
				return exchange
			}
		}
		return state.runtimeExchange
	}
	return nil
}

func (i *InOutOrder) runtimeExchangeName() string {
	state := i.orderState()
	if state == nil {
		return ""
	}
	if exchange := i.runtimeExchange(); exchange != nil {
		if info := exchange.Info(); info != nil {
			return info.ID
		}
	}
	return ""
}

func (i *InOutOrder) runtimeNamespace() string {
	if state := i.orderState(); state != nil && state.runtimeConfig != nil {
		return state.runtimeConfig.Name
	}
	return ""
}

type InOutEdit struct {
	Order  *InOutOrder
	Action string
}

func (i *InOutOrder) SetInfo(key string, val interface{}) {
	i.loadInfo()
	if val == nil {
		delete(i.Info, key)
	} else {
		oldVal, _ := i.Info[key]
		if val == oldVal {
			// 无需修改
			return
		}
		i.Info[key] = val
	}
	i.DirtyInfo = true
	if i.infoHook != nil {
		i.infoHook(i, key, val)
	}
}

// SetInfoHook registers an observer of SetInfo (val == nil means deleted). It is
// copied by Clone. Execution-backed order views use it to keep strategy-written
// keys across view rebuilds; plain orders never set it.
func (i *InOutOrder) SetInfoHook(hook func(od *InOutOrder, key string, val interface{})) {
	i.infoHook = hook
}

func (i *InOutOrder) loadInfo() {
	if i.Info == nil {
		i.Info = decodeIOrderInfo(i.IOrder.Info)
	}
	if i.OCOGroup == "" {
		if g, ok := i.Info[OdInfoOCOGroup].(string); ok && g != "" {
			i.OCOGroup = g
		}
	}
}

func (i *InOutOrder) GetInfoFloat64(key string) float64 {
	i.loadInfo()
	val, ok := i.Info[key]
	if !ok {
		return 0
	}
	// strat.Info stores strings; a numeric string must read back as its number, not as 0.
	if str, isStr := val.(string); isStr {
		f, _ := stats.ToFloat64(strings.TrimSpace(str))
		return f
	}
	return stats.ConvertFloat64(val)
}

func (i *InOutOrder) GetInfoInt64(key string) int64 {
	i.loadInfo()
	val, ok := i.Info[key]
	if !ok {
		return 0
	}
	if str, isStr := val.(string); isStr {
		str = strings.TrimSpace(str)
		if n, err := stats.ToInt64(str); err == nil {
			return n
		}
		f, _ := stats.ToFloat64(str)
		return int64(f)
	}
	return stats.ConvertInt64(val)
}

func (i *InOutOrder) GetInfoString(key string) string {
	i.loadInfo()
	return utils2.GetMapVal(i.Info, key, "")
}

func (i *InOutOrder) EnterCost() float64 {
	if i.Enter.Filled == 0 {
		return 0
	}
	var price float64
	if i.Enter.Average > 0 {
		price = i.Enter.Average
	} else if i.Enter.Price > 0 {
		price = i.Enter.Price
	} else {
		price = i.InitPrice
	}
	return stats.NanInfTo(i.Notional(price, i.Enter.Filled), 0)
}

func (i *InOutOrder) HoldCost() float64 {
	holdCost := i.EnterCost()
	if i.Exit != nil && i.Exit.Filled > 0 {
		holdCost -= i.Notional(i.Exit.Average, i.Exit.Filled)
	}
	return holdCost
}

func (i *InOutOrder) HoldAmount() float64 {
	entAmt := i.Enter.Filled
	if entAmt == 0 {
		return 0
	}
	if i.Exit != nil {
		entAmt -= i.Exit.Filled
	}
	return entAmt
}

func (i *InOutOrder) key(stamp int64) string {
	side := "long"
	if i.Short {
		side = "short"
	}
	enterAt := strconv.FormatInt(stamp, 10)
	parts := []string{i.Symbol, i.Strategy, side, i.EnterTag, enterAt}
	if i.Sid > 0 {
		// the same symbol listed by two markets is two instruments: the sid keeps their orders apart
		parts = append(parts, strconv.FormatInt(i.Sid, 10))
	}
	return strings.Join(parts, "|")
}

func (i *InOutOrder) Key() string {
	if i.idKey != "" {
		return i.idKey
	}
	i.idKey = i.key(i.EnterAt)
	return i.idKey
}

/*
KeyAlign 开单时间戳按时间周期对齐，方便回测和实盘订单对比
*/
func (i *InOutOrder) KeyAlign() string {
	tfMSecs := int64(utils2.TFToSecs(i.Timeframe) * 1000)
	timeMS := int64(math.Round(float64(i.EnterAt)/float64(tfMSecs))) * tfMSecs
	return i.key(timeMS)
}

/*
ClientId
Generate the adapter's ClientOrderId
生成交易所的ClientOrderId
The exchange boundary selects the format required by the adapter.
*/
func (i *InOutOrder) ClientId(random bool) string {
	client := i.GetInfoString(OdInfoClientID)
	return exgvenue.BuildClientOrderID(i.runtimeExchange(), i.runtimeExchangeName(), i.runtimeNamespace(), i.ID, client, random)
}

func fireOdEdit(od *InOutOrder, action string) {
	var listener func(*InOutOrder, string)
	var envReal bool
	if od != nil && od.state != nil {
		listener = od.state.GetEditListener()
		envReal = od.state.softwareEditEnabled() || od.state.runtimeCore != nil && od.state.runtimeCore.IsReal()
	}
	if listener == nil || !envReal || od == nil || od.ID <= 0 {
		return
	}
	// An execution-backed (Hub) order carries its lot and is edited while it is
	// still unfilled (Init): the owner holds the resting entry, so the edit must
	// reach it. Every other order is forwarded only once it has been entered.
	if _, hubLot := od.Info["shared_lot"].(string); od.Status > InOutStatusInit || hubLot {
		listener(od, action)
	}
}

/*
Return to modify the lock of the current order. A successful return indicates that the lock has been obtained
返回修改当前订单的锁，返回成功表示已获取锁
*/
func (i *InOutOrder) Lock() *deadlock.Mutex {
	odKey := i.Key()
	state := i.orderState()
	// An unbound order gets a private throwaway mutex from the nil-safe
	// registry accessor.
	lock := state.GetOrderLock(odKey)
	var got = int32(0)
	if state.Live() {
		// Real time mode with added deadlock detection
		// 实时模式，增加死锁检测
		stack := errs.CallStack(3, 20)
		time.AfterFunc(time.Second*5, func() {
			if atomic.LoadInt32(&got) == 1 {
				return
			}
			log.Error("order DeadLock found", zap.String("key", odKey), zap.String("stack", stack))
		})
	}
	lock.Lock()
	atomic.StoreInt32(&got, 1)
	return lock
}

func (i *InOutOrder) NanInfTo(v float64) {
	if i == nil {
		return
	}
	i.IOrder.NanInfTo(v)
	i.Enter.NanInfTo(v)
	i.Exit.NanInfTo(v)
}

func (i *InOutOrder) RealEnterMS() int64 {
	if i.Enter != nil {
		if i.Enter.UpdateAt > 0 {
			return i.Enter.UpdateAt
		} else if i.Enter.CreateAt > 0 {
			return i.Enter.CreateAt
		}
	}
	return i.EnterAt
}

func (i *InOutOrder) RealExitMS() int64 {
	if i.Exit != nil {
		if i.Exit.UpdateAt > 0 {
			return i.Exit.UpdateAt
		} else if i.Exit.CreateAt > 0 {
			return i.Exit.CreateAt
		}
	}
	return i.ExitAt
}

func cloneOrderInfoVal(v interface{}) interface{} {
	switch tv := v.(type) {
	case *TriggerState:
		return tv.Clone()
	case *TPLadderState:
		return tv.Clone()
	case *OrderLedger:
		return tv.Clone()
	default:
		return v
	}
}

func (i *InOutOrder) Clone() *InOutOrder {
	if i == nil {
		return nil
	}
	i.loadInfo()
	clone := &InOutOrder{
		IOrder:     i.IOrder.Clone(),
		Enter:      i.Enter.Clone(),
		Exit:       i.Exit.Clone(),
		Info:       make(map[string]interface{}, len(i.Info)),
		OCOGroup:   i.OCOGroup,
		DirtyMain:  i.DirtyMain,
		DirtyEnter: i.DirtyEnter,
		DirtyExit:  i.DirtyExit,
		DirtyInfo:  i.DirtyInfo,
		idKey:      i.idKey,
		state:      i.state,
		infoHook:   i.infoHook,
	}
	for k, v := range i.Info {
		clone.Info[k] = cloneOrderInfoVal(v)
	}
	clone.ledger, _ = clone.Info[OdInfoLedger].(*OrderLedger)
	return clone
}

/*
LegalDoneProfits
Calculate the fiat value of realized profits
计算已实现利润的法币价值
*/
