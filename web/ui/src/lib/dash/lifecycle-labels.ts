import * as m from '../paraglide/messages';
import type { LifecycleEvent } from './lifecycle';

export const lifecycleKinds = {
	startup: m.lifecycle_startup,
	disconnect: m.lifecycle_disconnect,
	recovery: m.lifecycle_recovery,
	error: m.live_error,
	stop_requested: m.lifecycle_stop_requested,
	cancel_orders: m.lifecycle_cancel_orders,
	order_finality: m.lifecycle_order_finality,
	positions: m.lifecycle_positions,
	stopped: m.lifecycle_stopped
} satisfies Record<LifecycleEvent['kind'], () => string>;

export const lifecycleResults = {
	started: { label: m.lifecycle_started, color: 'bb-muted' },
	ok: { label: m.lifecycle_ok, color: 'text-success' },
	failed: { label: m.lifecycle_failed, color: 'text-error' },
	not_performed: { label: m.lifecycle_not_performed, color: 'text-warning' },
	unconfirmed: { label: m.lifecycle_unconfirmed, color: 'text-warning' },
	interrupted: { label: m.lifecycle_interrupted, color: 'text-warning' },
	unknown: { label: m.live_unknown, color: 'bb-muted' }
} satisfies Record<LifecycleEvent['result'] | 'unknown', { label: () => string; color: string }>;

/** Localized "stage · result" of an event; codes this build does not know read as unknown. */
export function lifecycleText(kind: string, result: string): string {
	const stage = Object.hasOwn(lifecycleKinds, kind)
		? lifecycleKinds[kind as keyof typeof lifecycleKinds]
		: m.live_unknown;
	const outcome = Object.hasOwn(lifecycleResults, result)
		? lifecycleResults[result as keyof typeof lifecycleResults]
		: lifecycleResults.unknown;
	return `${stage()} · ${outcome.label()}`;
}
