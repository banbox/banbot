import * as m from '$lib/paraglide/messages.js';
import type { Effect, PushError } from './logic';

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
	none: m.advice_effect_none
};
const errors: Record<PushError, () => string> = {
	required: m.advice_err_required,
	text: m.advice_err_text,
	range: m.advice_err_range,
	ttl: m.advice_err_ttl
};

export const kindLabel = (v: string) => pick(kinds, v);
export const statusLabel = (v: string) => pick(statuses, v);
export const stateLabel = (v: string) => pick(states, v);
export const actionLabel = (v: string) => pick(actions, v);
export const effectLabel = (v: Effect) => effects[v]();
export const pushErrorLabel = (v: PushError) => errors[v]();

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
