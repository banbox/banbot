import * as m from '$lib/paraglide/messages.js';
import type { rejectCodes } from './account-snapshot';

const labels: Record<(typeof rejectCodes)[number], () => string> = {
	insufficient_funds: m.mm_reject_insufficient_funds,
	session_closed: m.mm_reject_session_closed,
	unknown_instrument: m.mm_reject_unknown_instrument,
	position_closed: m.mm_reject_position_closed,
	expired: m.mm_reject_expired,
	price_off_tick: m.mm_reject_price_off_tick,
	no_margin_model: m.mm_reject_no_margin_model,
	underlying_unavailable: m.mm_reject_underlying_unavailable,
	order_halted: m.mm_reject_order_halted,
	limit_off_tick: m.mm_reject_limit_off_tick,
	risk_limit: m.mm_reject_risk_limit,
	spot_short: m.mm_reject_spot_short,
	no_short: m.mm_reject_no_short,
	bad_input: m.mm_reject_bad_input,
	suspended: m.mm_reject_suspended,
	close_only: m.mm_reject_close_only,
	not_sellable: m.mm_reject_not_sellable,
	exceeds_sellable: m.mm_reject_exceeds_sellable,
	below_lot: m.mm_reject_below_lot,
	below_min_qty: m.mm_reject_below_min_qty,
	below_min_notional: m.mm_reject_below_min_notional,
	limit_up: m.mm_reject_limit_up,
	limit_down: m.mm_reject_limit_down,
	self_cross: m.mm_reject_self_cross,
	admission_limit: m.mm_reject_admission_limit,
	entries_closed: m.mm_reject_entries_closed,
	account_not_ready: m.mm_reject_account_not_ready,
	stale_entry: m.mm_reject_stale_entry,
	fx_unavailable: m.mm_reject_fx_unavailable,
	value_unavailable: m.mm_reject_value_unavailable,
	rounds_to_zero: m.mm_reject_rounds_to_zero,
	roll_close_deferred: m.mm_reject_roll_close_deferred,
	roll_close_failed: m.mm_reject_roll_close_failed,
	venue_refused: m.mm_reject_venue_refused,
	venue_insufficient_funds: m.mm_reject_venue_insufficient_funds,
	venue_insufficient_margin: m.mm_reject_venue_insufficient_margin,
	venue_risk_limit: m.mm_reject_venue_risk_limit,
	venue_precision: m.mm_reject_venue_precision,
	venue_reduce_only: m.mm_reject_venue_reduce_only,
	venue_would_trigger: m.mm_reject_venue_would_trigger,
	venue_not_tradable: m.mm_reject_venue_not_tradable,
	venue_account_restricted: m.mm_reject_venue_account_restricted,
	venue_position_mode: m.mm_reject_venue_position_mode,
	venue_throttled: m.mm_reject_venue_throttled,
	venue_unknown_outcome: m.mm_reject_venue_unknown_outcome
};

/** The translated label of a typed rejection code; an unknown code is shown as it is. */
export function rejectLabel(code: string): string {
	return (labels as Record<string, (() => string) | undefined>)[code]?.() ?? code;
}
