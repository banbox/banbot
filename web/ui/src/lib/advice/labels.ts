import * as m from '$lib/paraglide/messages.js';
import { fmtNum } from '$lib/format';
import { costKind, type Effect, type PushError } from './logic';

const pick = (map: Record<string, () => string>, key: string) => map[key]?.() ?? key;

const kinds = {
	posture: m.advice_kind_posture,
	entry_review: m.advice_kind_entry_review,
	exit_review: m.advice_kind_exit_review,
	entry_proposal: m.advice_kind_entry_proposal
};
const statuses = {
	pending: m.advice_status_pending,
	ok: m.advice_status_ok,
	timeout: m.advice_status_timeout,
	invalid: m.advice_status_invalid,
	refused: m.advice_status_refused,
	error: m.advice_status_error,
	over_budget: m.advice_status_over_budget,
	stale: m.advice_status_stale,
	expired: m.advice_status_expired,
	abandoned: m.advice_status_abandoned,
	miss: m.advice_status_miss
};
const states = {
	none: m.advice_state_none,
	active: m.advice_state_active,
	expired: m.advice_state_expired,
	not_yet_visible: m.advice_state_not_yet_visible
};
const actions = {
	normal: m.advice_action_normal,
	reduce: m.advice_action_reduce,
	long_only: m.advice_action_long_only,
	short_only: m.advice_action_short_only,
	no_new: m.advice_action_no_new
};
const effects: Record<Effect, () => string> = {
	not_enforced: m.advice_effect_not_enforced,
	passed: m.advice_effect_passed,
	reduced: m.advice_effect_reduced,
	blocked: m.advice_effect_blocked,
	exited: m.advice_effect_exited,
	stop_moved: m.advice_effect_stop_moved,
	dropped: m.advice_effect_dropped,
	stop_held: m.ux20_effect_stop_held,
	none: m.advice_effect_none
};
const errors: Record<Exclude<PushError, 'ttl'>, () => string> = {
	required: m.advice_err_required,
	text: m.advice_err_text,
	range: m.advice_err_range
};

export const kindLabel = (v: string) => pick(kinds, v);
export const statusLabel = (v: string) => pick(statuses, v);
export const stateLabel = (v: string) => pick(states, v);
export const actionLabel = (v: string) => pick(actions, v);
export const effectLabel = (v: Effect) => effects[v]();
/** maxMinutes is the longest validity the form accepts, named by the ttl error. */
export const pushErrorLabel = (v: PushError, maxMinutes: number) =>
	v === 'ttl' ? m.ux14_advice_err_ttl({ max: maxMinutes }) : errors[v]();

const skips = {
	posture_blocked: m.ux8_review_skip_posture_blocked,
	ineligible_tf: m.ux8_review_skip_ineligible_tf,
	aux_tf: m.ux8_review_skip_aux_tf,
	rate: m.ux8_review_skip_rate,
	queue_full: m.ux8_review_skip_queue_full,
	budget: m.ux8_review_skip_budget,
	breaker: m.ux8_review_skip_breaker,
	deadline: m.ux8_review_skip_deadline,
	no_data: m.ux8_review_skip_no_data,
	store: m.ux8_review_skip_store
};
export const skipLabel = (v: string) => pick(skips, v);

const proposals = {
	model_none: m.advice_propose_code_model_none,
	timeout: m.advice_propose_code_timeout,
	error: m.advice_propose_code_error,
	invalid: m.advice_propose_code_invalid,
	refused: m.advice_propose_code_refused,
	over_budget: m.advice_propose_code_over_budget,
	queue_full: m.advice_propose_code_queue_full,
	breaker: m.advice_propose_code_breaker,
	posture_priority: m.advice_propose_code_posture_priority,
	not_covered: m.advice_propose_code_not_covered,
	bar_expired: m.advice_propose_code_bar_expired,
	stale_bar: m.advice_propose_code_stale_bar,
	stale_price: m.advice_propose_code_stale_price,
	price_rescaled: m.advice_propose_code_price_rescaled,
	entries_paused: m.advice_propose_code_entries_paused,
	input_too_large: m.advice_propose_code_input_too_large,
	abandoned: m.advice_propose_code_abandoned,
	no_time: m.advice_propose_code_no_time
};
export const proposalLabel = (v: string) => pick(proposals, v);

const proposalBreakers = { questions_failing: m.advice_propose_breaker_questions_failing };
export const proposalBreakerLabel = (v: string) => pick(proposalBreakers, v);

const triggers = { cadence: m.ux14_trigger_cadence, adverse: m.ux14_trigger_adverse };
export const triggerLabel = (v: string) => pick(triggers, v);

const failures = {
	unauthorized: m.ux8_err_unauthorized,
	forbidden: m.ux8_err_forbidden,
	payment_required: m.ux8_err_payment_required,
	model_not_found: m.ux8_err_model_not_found,
	not_found: m.ux8_err_not_found,
	bad_request: m.ux8_err_bad_request,
	rate_limited: m.ux8_err_rate_limited,
	unreachable: m.ux8_err_unreachable,
	timeout: m.ux8_err_timeout,
	provider_error: m.ux8_err_provider_error,
	bad_response: m.ux8_err_bad_response,
	invalid_answer: m.ux8_err_invalid_answer,
	refused: m.ux8_err_refused,
	no_data: m.ux8_err_no_data,
	panic: m.ux8_err_panic,
	over_budget: m.ux8_err_over_budget,
	error: m.ux8_err_error,
	stale: m.ux8_err_stale,
	expired: m.ux8_err_expired,
	abandoned: m.ux8_err_abandoned
};
export const failureLabel = (v: string) => pick(failures, v);
const hints = {
	unauthorized: m.ux8_hint_unauthorized,
	model_not_found: m.ux8_hint_model_not_found,
	not_found: m.ux8_hint_not_found,
	unreachable: m.ux8_hint_unreachable,
	no_data: m.ux8_hint_no_data
};
export const failureHint = (v: string) => (hints as Record<string, () => string>)[v]?.() ?? '';

export const usd = (v: number) => `$${fmtNum(v, { digits: 4 })}`;

/** A total in USD that says which part of it is an estimate. */
export function costText(value: number, estimated: number | undefined): string {
	const kind = costKind(value, estimated);
	if (kind === 'known') return usd(value);
	if (kind === 'estimated') return m.ux8_cost_estimated({ usd: usd(value) });
	return m.ux8_cost_partly({ usd: usd(value), estimated: usd(estimated!) });
}

const APPLIED: Record<string, () => string> = {
	veto: m.ux20_act_veto,
	close: m.ux20_act_close,
	shrink: m.ux20_act_shrink,
	reduce: m.ux20_act_reduce,
	stop: m.ux20_act_stop,
	held: m.ux20_act_held
};
export const appliedLabel = (name: string): string => APPLIED[name]?.() ?? name;

// Why an answer of ai_advice.review.apply changed nothing.
const DROPPED: Record<string, () => string> = {
	expired_order_closed: m.ux20_drop_expired_order_closed,
	expired_stop: m.ux20_drop_expired_stop,
	expired_stale: m.ux20_drop_expired_stale,
	limit_reached: m.ux20_drop_limit_reached,
	expired_queue_full: m.ux20_drop_expired_queue_full,
	expired_no_bar: m.ux20_drop_expired_no_bar,
	expired_run_ended: m.ux20_drop_expired_run_ended,
	superseded_by_exit: m.ux20_drop_superseded_by_exit,
	superseded_by_strategy_exit: m.ux20_drop_superseded_by_strategy_exit,
	superseded_by_review: m.ux20_drop_superseded_by_review,
	opted_out: m.ux20_drop_opted_out,
	refused: m.ux20_drop_refused,
	nothing_to_apply: m.ux20_drop_nothing_to_apply
};
export const droppedLabel = (name: string): string => DROPPED[name]?.() ?? name;
