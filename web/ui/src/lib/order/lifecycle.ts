import type { ExOrder, InOutOrder } from './types';

export type OrderStage =
	| 'created'
	| 'signal'
	| 'accepted'
	| 'submitted'
	| 'confirmed'
	| 'partialFill'
	| 'fill'
	| 'edit'
	| 'cancelRequested'
	| 'canceled'
	| 'stopLoss'
	| 'takeProfit'
	| 'closeReason';

export interface OrderEvent {
	stage: OrderStage;
	side?: 'enter' | 'exit';
	time?: number | null;
	tag?: string;
	orderId?: string;
	quantity?: number;
	prices?: number[];
	previousPrice?: number;
}

export interface SimulatedOrderEvent {
	kind: string;
	time_ms: number | null;
}

export function simulatedOrderLifecycle(records: readonly SimulatedOrderEvent[]): OrderEvent[] {
	return records.flatMap((record): OrderEvent[] => {
		const time = record.time_ms;
		switch (record.kind) {
			case 'entry_created':
				return [{ stage: 'submitted', side: 'enter', time }];
			case 'entry_filled':
				return [{ stage: 'fill', side: 'enter', time }];
			case 'exit_created':
				return [{ stage: 'submitted', side: 'exit', time }];
			case 'exit_filled':
				return [{ stage: 'fill', side: 'exit', time }];
			case 'closed_unfilled':
				return [{ stage: 'canceled', side: 'enter', time }];
			default:
				return [];
		}
	});
}

export function mergeOrderLifecycle(
	order: InOutOrder,
	recorded: readonly OrderEvent[],
	recordedSignalsOnly = false
): OrderEvent[] {
	const snapshot = orderLifecycle(order, recordedSignalsOnly);
	const fallback = snapshot.filter(
		(event) =>
			!recorded.some(
				(fact) =>
					fact.side === event.side &&
					(fact.stage === event.stage ||
						(fact.stage === 'accepted' && event.stage === 'signal' && event.time === undefined) ||
						(fact.stage === 'partialFill' &&
							event.stage === 'fill' &&
							event.quantity === undefined))
			)
	);
	if (!recorded.length) return fallback;
	const facts = recorded.map((fact) => {
		if (fact.stage !== 'fill' || fact.quantity !== undefined || fact.orderId) return fact;
		const fill = snapshot.find(
			(event) => event.stage === 'fill' && event.side === fact.side && event.time === fact.time
		);
		return fill ? { ...fact, quantity: fill.quantity, prices: fill.prices } : fact;
	});
	return [...facts, ...fallback].sort((a, b) => (a.time ?? Infinity) - (b.time ?? Infinity));
}

function positive(value: unknown): value is number {
	return typeof value === 'number' && Number.isFinite(value) && value > 0;
}

function time(value?: number) {
	return positive(value) ? value : undefined;
}

function fill(order: ExOrder | undefined, side: 'enter' | 'exit'): OrderEvent {
	if (!positive(order?.filled)) return { stage: 'fill', side };
	return {
		stage: 'fill',
		side,
		time: time(order?.update_at),
		quantity: order?.filled,
		prices: positive(order?.average) ? [order.average] : undefined
	};
}

export function orderLifecycle(order: InOutOrder, recordedSignalsOnly = false): OrderEvent[] {
	const entryFill = fill(order.enter, 'enter');
	const exitFill = fill(order.exit, 'exit');
	const entrySubmitted = time(order.enter?.create_at);
	const exitSubmitted = time(order.exit?.create_at);
	const exitRequested = time(order.exit_at);
	// Local fills overwrite exit.create_at and exit_at. Projections may also
	// store the fill in exit_at. These timestamps cannot recover an exit request.
	const hasExitRequestTime =
		!recordedSignalsOnly &&
		exitRequested !== undefined &&
		(exitFill.quantity === undefined || (exitFill.time != null && exitRequested < exitFill.time));
	return [
		{ stage: 'created', time: time(order.enter_at) },
		{ stage: 'signal', side: 'enter', tag: order.enter_tag || undefined },
		{
			stage: 'submitted',
			side: 'enter',
			time:
				entryFill.quantity !== undefined && entrySubmitted === entryFill.time
					? undefined
					: entrySubmitted,
			orderId: order.enter?.order_id || undefined
		},
		entryFill,
		protection(order.info?.StopLoss, undefined, 'stopLoss'),
		protection(order.info?.TakeProfit, order.info?.TakeProfits, 'takeProfit'),
		{
			stage: 'signal',
			side: 'exit',
			tag: order.exit_tag || undefined,
			time: order.exit_tag && hasExitRequestTime ? exitRequested : undefined
		},
		{
			stage: 'submitted',
			side: 'exit',
			time:
				exitFill.quantity !== undefined && exitSubmitted === exitFill.time
					? undefined
					: exitSubmitted,
			orderId: order.exit?.order_id || undefined
		},
		exitFill,
		{
			stage: 'closeReason',
			side: 'exit',
			tag: order.status >= 4 ? order.exit_tag || undefined : undefined
		}
	];
}

function protection(
	trigger: unknown,
	ladder: unknown,
	stage: 'stopLoss' | 'takeProfit'
): OrderEvent {
	const state = trigger as { price?: number; old?: { price?: number } } | undefined;
	const rungs = (ladder as { rungs?: { price?: number }[] } | undefined)?.rungs;
	const prices = [
		state?.price,
		...(Array.isArray(rungs) ? rungs.map((rung) => rung?.price) : [])
	].filter(positive);
	return {
		stage,
		prices: prices.length ? prices : undefined,
		previousPrice: positive(state?.old?.price) ? state.old.price : undefined
	};
}

export function eventCandleIndex(
	bars: ReadonlyArray<{ timestamp: number }>,
	timestamp: number,
	periodMS: number
) {
	// History may have gaps. An event only belongs to a candle that covers it.
	const index = bars.findLastIndex((bar) => bar.timestamp <= timestamp);
	return index >= 0 && timestamp < bars[index].timestamp + periodMS ? index : -1;
}
