package orders

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"

	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

// NewOrderMessage builds the rpc entry/exit notification payload for a filled
// order leg. ok is false when the leg is missing, not closed or has no fill,
// which are the cases the order callbacks skip. live.sendOrderMsgWithRuntime
// and the execution-backed runtimes share this builder.
func NewOrderMessage(od *ormo.InOutOrder, isEnter bool, account string) (msg map[string]interface{}, ok bool) {
	if od == nil {
		return nil, false
	}
	msgType := notify.MsgTypeExit
	subOd := od.Exit
	action := "Close Long"
	if od.Short {
		action = "Close Short"
	}
	if isEnter {
		msgType = notify.MsgTypeEntry
		subOd = od.Enter
		action = "Open Long"
		if od.Short {
			action = "Open Short"
		}
	}
	if subOd == nil || subOd.Status != ormo.OdStatusClosed || subOd.Filled == 0 {
		return nil, false
	}
	filled, price := subOd.Filled, subOd.Average
	return map[string]interface{}{
		"type":          msgType,
		"account":       account,
		"action":        action,
		"enter_tag":     od.EnterTag,
		"exit_tag":      od.ExitTag,
		"side":          subOd.Side,
		"short":         od.Short,
		"leverage":      od.Leverage,
		"amount":        filled,
		"price":         price,
		"value":         od.Notional(price, filled),
		"cost":          od.Notional(price, filled) / od.Leverage,
		"strategy":      od.Strategy,
		"pair":          od.Symbol,
		"timeframe":     od.Timeframe,
		"profit":        od.Profit,
		"profit_rate":   od.ProfitRate,
		"max_pft_rate":  od.MaxPftRate,
		"max_draw_down": od.MaxDrawDown,
	}, true
}

// SignalMaxDelayInfoKey is the EnterReq.Infos key that sets the per-signal max
// follow delay (seconds); Infos are copied into the order's Info on creation.
const SignalMaxDelayInfoKey = "max_delay_secs"

// SignalMarginModeInfoKey is the EnterReq.Infos key a strategy sets to declare
// the margin mode (cross/isolated) its order trades under; Infos are copied
// into the order's Info on creation. The order itself carries no margin mode
// (the exchange account setting applies), so without this key the signal's
// margin_mode is empty rather than guessed.
const SignalMarginModeInfoKey = "margin_mode"

// SignalMarginMode returns the declared margin mode of the order, normalized to
// "cross" or "isolated"; any other or missing value yields "".
func SignalMarginMode(od *ormo.InOutOrder) string {
	if od == nil || od.IOrder == nil {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(od.GetInfoString(SignalMarginModeInfoKey))) {
	case "cross", "crossed":
		return "cross"
	case "isolated":
		return "isolated"
	}
	return ""
}

// ResolveSignalMaxDelay picks the follow delay in seconds by priority: the
// order's own Info["max_delay_secs"] (single signal) > strategy > config > 0.
// A non-positive value at one level falls through to the next; 0 lets bansite
// use the signal's default delay.
func ResolveSignalMaxDelay(od *ormo.InOutOrder, stratSecs, cfgSecs int32) int32 {
	if od != nil {
		_ = od.GetInfoFloat64(SignalMaxDelayInfoKey) // loads Info lazily; the raw value is parsed below
		raw := od.Info[SignalMaxDelayInfoKey]
		if v := parseSecs(raw); v > 0 {
			return v
		}
	}
	if stratSecs > 0 {
		return stratSecs
	}
	if cfgSecs > 0 {
		return cfgSecs
	}
	return 0
}

func parseSecs(raw interface{}) int32 {
	var f float64
	switch v := raw.(type) {
	case string:
		n, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			return 0
		}
		f = n
	case float64:
		f = v
	case float32:
		f = float64(v)
	case int:
		f = float64(v)
	case int32:
		f = float64(v)
	case int64:
		f = float64(v)
	case json.Number:
		n, err := v.Float64()
		if err != nil {
			return 0
		}
		f = n
	default:
		return 0
	}
	if f <= 0 || f > math.MaxInt32 {
		return 0
	}
	return int32(f)
}

// signalOrderBase identifies the position independent of order splits.
// CutPart bumps the remaining order's EnterAt (and so its Key()) after every
// partial exit, so Key() cannot link a later exit to the entry that was sent
// earlier; Enter.CreateAt survives splits and restarts. The sid is part of the identity: one symbol listed by two
// markets is two instruments with their own positions.
func signalOrderBase(od *ormo.InOutOrder) string {
	side := "long"
	if od.Short {
		side = "short"
	}
	at := od.EnterAt
	if od.Enter != nil && od.Enter.CreateAt > 0 {
		at = od.Enter.CreateAt
	}
	return strings.Join([]string{od.Symbol, strconv.FormatInt(od.Sid, 10), od.Strategy, side, od.EnterTag, strconv.FormatInt(at, 10)}, "|")
}

// SignalEnterLocalID is the stable local_id of an order's entry leg; it stays
// the same after partial exits split the order.
func SignalEnterLocalID(od *ormo.InOutOrder) string {
	return signalOrderBase(od) + "#enter"
}

// SignalExitLocalID is the stable local_id of one exit leg. Partial exits share
// the entry base, so ExitAt tells the legs apart.
func SignalExitLocalID(od *ormo.InOutOrder) string {
	return signalOrderBase(od) + "#exit#" + strconv.FormatInt(od.ExitAt, 10)
}

// NewSignalOrderMsg builds the bansite signalOrder payload for a filled order
// leg. ok is false when the leg is missing, not closed or has no fill, or the
// order is not a real-money live order (realLive false).
func NewSignalOrderMsg(od *ormo.InOutOrder, isEnter bool, secret string, maxDelaySecs int32, realLive bool) (msg *notify.SignalOrderMsg, ok bool) {
	if od == nil || od.IOrder == nil || !realLive {
		return nil, false
	}
	leg, tag := od.Exit, od.ExitTag
	localID, entryID := "", ""
	intent := ormo.ExitIntentOf(od)
	if isEnter {
		intent = ormo.EnterIntentOf(od)
		leg, tag = od.Enter, od.EnterTag
		localID = SignalEnterLocalID(od)
	} else {
		localID = SignalExitLocalID(od)
		entryID = SignalEnterLocalID(od)
	}
	if leg == nil || leg.Status != ormo.OdStatusClosed || leg.Filled <= 0 {
		return nil, false
	}
	tradedAt := leg.UpdateAt
	if tradedAt <= 0 {
		tradedAt = leg.CreateAt
	}
	if tradedAt <= 0 {
		tradedAt = od.EnterAt
		if !isEnter && od.ExitAt > 0 {
			tradedAt = od.ExitAt
		}
	}
	return &notify.SignalOrderMsg{
		Secret:       secret,
		LocalID:      localID,
		OrderID:      leg.OrderID,
		EntryLocalID: entryID,
		Symbol:       od.Symbol,
		Timeframe:    od.Timeframe,
		Side:         leg.Side,
		IsShort:      od.Short,
		Leverage:     od.Leverage,
		MarginMode:   SignalMarginMode(od),
		Strategy:     od.Strategy,
		Tag:          tag,
		MaxDelaySecs: maxDelaySecs,
		Price:        leg.Price,
		Amount:       leg.Amount,
		Filled:       leg.Filled,
		Average:      leg.Average,
		Cost:         od.Notional(leg.Average, leg.Filled),
		Fee:          leg.Fee,
		FeeAsset:     leg.FeeType,
		Status:       int32(leg.Status),
		TradedAt:     tradedAt,

		Sid:           od.Sid,
		SignalVersion: notify.SignalVersion,
		IsExit:        intent.IsExit,
		PositionSide:  intent.PositionSide,
	}, true
}

// ApplySignalInstrument fills the instrument identity fields of a signal message from the catalog instrument and
// the market label / trading venue id serving it. ins may be nil (unknown sid): the fields stay empty.
func ApplySignalInstrument(msg *notify.SignalOrderMsg, ins *orm.Instrument, market, venue string) {
	if msg == nil {
		return
	}
	msg.Market, msg.Venue = market, venue
	if ins == nil {
		return
	}
	msg.Asset, msg.Kind, msg.Scope = ins.Asset, ins.Kind, ins.Scope
	msg.Base, msg.Quote, msg.Multiplier = ins.Base, ins.Quote, ins.Multiplier
	// banexg amounts of linear crypto contracts are base units; a catalog row may still state the contract size
	if ins.Asset == banexg.AssetCrypto && !ins.Inverse && (ins.Kind == orm.KindPerp || ins.Kind == orm.KindFuture) {
		msg.Multiplier = 1
	}
}
