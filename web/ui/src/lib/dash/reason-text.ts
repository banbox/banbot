import * as m from '$lib/paraglide/messages';
import { failureReason, type ReasonCode } from './ai-safety-logic';

const rule = (text: () => string) => () => m.ais_err_rule({ rule: text() });

/** Plain-language text of every reason code. */
const TEXTS: Record<ReasonCode, () => string> = {
	kill_switch: m.ais_reason_kill,
	principal_paused: m.ais_why_principal_paused,
	daily_limit: rule(m.ais_rule_daily_limit),
	rule_order_limit: rule(m.ais_rule_order_limit),
	rule_cumulative_limit: rule(m.ais_rule_cumulative_limit),
	rule_reduce_only: rule(m.ais_rule_reduce_only),
	rule_not_active: rule(m.ais_rule_not_active),
	rule_symbol: rule(m.ais_rule_pair_not_allowed),
	rule_strategy: rule(m.ais_rule_strategy_not_allowed),
	rule_param: rule(m.ais_rule_param_not_allowed),
	rule_missing: rule(m.ais_rule_no_rule),
	preview_changed: m.approvals_preview_changed,
	approval_expired: m.approvals_expired,
	authorization_changed: m.approvals_authorization_changed,
	targets_unconfirmed: m.approvals_targets_unconfirmed,
	execution_unconfirmed: m.approvals_execution_unconfirmed,
	dispatch_interrupted: m.approvals_dispatch_interrupted,
	remote_command_limit: m.approvals_remote_command_limit,
	entry_rejected: m.approvals_entry_rejected
};

/** Text of a failed approval's reason: by code, else the backend's own text, else "result unknown". */
export function reasonCodeText(code: string | undefined, raw: string | undefined): string {
	const reason = failureReason(code, raw);
	if (reason.key) return TEXTS[reason.key]();
	return reason.raw || m.approvals_unknown();
}
