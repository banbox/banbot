package script

// Operation kinds understood by Confirm.
const (
	OpPut        = "put"
	OpActivate   = "activate"
	OpRollback   = "rollback"
	OpDisable    = "disable"
	OpRunEffects = "run_effects"
)

const blockedLiveTrade = "真实账户的脚本交易需要预授权规则：请在 dashboard 创建（或批准 Agent 提出的）预授权规则；也可先在 dry_run/paper 环境使用或仅用通知能力"

func hasCap(cs []Capability, c Capability) bool {
	for _, x := range cs {
		if x == c {
			return true
		}
	}
	return false
}

// Confirm is the pure confirmation policy shared by MCP, Telegram and the UI.
//
//   - put (append-only version) never needs confirmation.
//   - activate/rollback/disable/run_effects: read-only research/ui scripts
//     (data.read/query/notify/ui/kv) are free; signal with only notify is free
//     (with an audit hint); anything with trade, any strategy, filter on a live
//     account, replacing a strategy/trade script, or net needs confirmation.
//   - trade on a live account is blocked (activate/rollback/run_effects)
//     unless Operation.PreAuthorized (a human-created pre-authorization rule
//     covers the script version); then it needs confirmation like any trade.
//     Disabling is never blocked.
func Confirm(op Operation) ConfirmDecision {
	var d ConfirmDecision
	need := func(code, reason string) {
		d.Required = true
		d.Reasons = append(d.Reasons, reason)
		d.ReasonCodes = append(d.ReasonCodes, code)
	}
	switch op.Kind {
	case OpPut:
		return d
	case OpActivate, OpRollback, OpDisable, OpRunEffects:
	default:
		need("unknown_operation", "未知操作类型 "+op.Kind+"，默认需要确认")
		d.setHints(baseHints(op), baseHintCodes)
		return d
	}
	trade := hasCap(op.Capabilities, CapTrade)
	notify := hasCap(op.Capabilities, CapNotify)
	net := hasCap(op.Capabilities, CapNet)

	if op.Kind == OpRunEffects {
		if trade {
			need("run_effects_trade", "run_effects 含 trade 能力，会产生真实交易意图")
		}
		if op.Slot == SlotStrategy {
			need("strategy_affects_orders", "strategy 槽会影响订单")
		}
	} else {
		if op.Slot == SlotStrategy {
			need("strategy_affects_orders", "strategy 槽会影响订单，需要确认")
		}
		if trade {
			need("has_trade_capability", "脚本含 trade 能力，需要确认")
		}
		if op.Slot == SlotFilter && op.LiveAccount {
			need("filter_changes_live_symbols", "filter 会改变实盘交易品种")
		}
		if op.Replacing && (op.Slot == SlotStrategy || trade) {
			need("replaces_active", "将替换正在生效的版本，请对比 diff 后确认")
		}
	}
	if net {
		need("has_net_capability", "脚本含 net 能力，会访问外部网络")
	}
	if trade {
		if op.LiveAccount && op.Kind != OpDisable {
			if op.PreAuthorized {
				need("live_trade_preauthorized", "真实账户交易：已有预授权规则，仍需人工确认本次变更")
			} else {
				d.Blocked = true
				d.BlockedWhy = blockedLiveTrade
				d.BlockedCode = "live_trade_blocked"
			}
		} else if op.DryRunEnv {
			need("dry_run_trade_needs_confirm", "dry_run/paper 环境允许 trade，但仍需确认")
		}
	}
	d.setHints(baseHints(op), baseHintCodes)
	if op.Slot == SlotSignal && notify && !trade && op.Kind != OpDisable && op.Kind != OpRunEffects {
		d.addHint("signal_notify_audit", "生效后需通知用户并写审计")
	}
	if trade && op.LiveAccount && op.PreAuthorized {
		hint := "预授权规则"
		if op.PreAuthSummary != "" {
			hint += "：" + op.PreAuthSummary
		}
		d.addHint("preauth_rule", hint)
		d.addHint("account", "账户")
		d.addHint("carrier_max_cost", "carrier 与 max_cost")
		d.addHint("preauth_rule_id", "预授权规则 id")
	}
	if op.Replacing || op.Slot == SlotStrategy || trade {
		d.addHint("show_diff", "展示新旧版本 diff")
	}
	return d
}

func baseHints(op Operation) []string {
	return []string{"脚本哈希", "能力清单", "触发器", "品种/周期"}
}

var baseHintCodes = []string{"script_hash", "capability_list", "triggers", "symbols_timeframes"}

func (d *ConfirmDecision) setHints(hints, codes []string) {
	d.PreviewHints = hints
	d.HintCodes = append([]string(nil), codes...)
}

func (d *ConfirmDecision) addHint(code, hint string) {
	d.PreviewHints = append(d.PreviewHints, hint)
	d.HintCodes = append(d.HintCodes, code)
}
