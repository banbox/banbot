import * as m from '$lib/paraglide/messages.js';

// the exit tags the framework itself writes (core ExitTag*); strategy tags are shown as they are
const labels: Record<string, () => string> = {
	cancel: m.ux23_exit_cancel,
	stop_loss: m.ux23_exit_stop_loss,
	take_profit: m.ux23_exit_take_profit,
	sl_take: m.ux23_exit_sl_take,
	trailing_stop: m.ux23_exit_trailing_stop,
	draw_down: m.ux23_exit_draw_down,
	user_exit: m.ux23_exit_user_exit,
	force_exit: m.ux23_exit_force_exit,
	third: m.ux23_exit_third,
	hedge_off: m.ux23_exit_hedge_off,
	bot_stop: m.ux23_exit_bot_stop,
	cli: m.ux23_exit_cli,
	fatal_err: m.ux23_exit_fatal_err,
	pair_del: m.ux23_exit_pair_del,
	data_stuck: m.ux23_exit_data_stuck,
	liquidation: m.ux23_exit_liquidation,
	ent_expire: m.ux23_exit_ent_expire,
	roll: m.ux23_exit_roll,
	expiry_guard: m.ux23_exit_expiry_guard,
	expiry: m.ux23_exit_expiry
};

/** A built-in exit tag as "label (tag)"; a strategy's own tag unchanged. */
export function exitTagText(tag: string): string {
	const label = Object.hasOwn(labels, tag) ? labels[tag] : undefined;
	return label ? `${label()} (${tag})` : tag;
}
