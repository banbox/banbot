export interface LifecycleEvent {
	at_ms: number;
	kind:
		| 'startup'
		| 'disconnect'
		| 'recovery'
		| 'error'
		| 'stop_requested'
		| 'cancel_orders'
		| 'order_finality'
		| 'positions'
		| 'stopped';
	result: 'started' | 'ok' | 'failed' | 'not_performed' | 'unconfirmed' | 'interrupted';
}

export interface LifecycleRun {
	started_ms: number;
	stopped_ms?: number;
	events: LifecycleEvent[];
}

export interface LifecycleScope {
	current: LifecycleRun | null;
	previous: LifecycleRun | null;
}

export interface LifecycleSnapshot {
	robot: LifecycleScope;
	owner?: LifecycleScope;
}

export function describeLifecycleRun(run: LifecycleRun, previous: boolean) {
	const status = run.stopped_ms ? 'stopped' : previous ? 'interrupted' : 'unknown';
	// Preserve the recorded order when two events share a timestamp.
	const events = (run.events ?? []).slice().sort((a, b) => a.at_ms - b.at_ms);
	return { status, events } as const;
}
