import assert from 'node:assert/strict';
import test from 'node:test';
import {
	eventCandleIndex,
	mergeOrderLifecycle,
	orderLifecycle,
	simulatedOrderLifecycle
} from './lifecycle.ts';

test('keeps missing signal times and unfilled orders empty', () => {
	const events = orderLifecycle({
		status: 0,
		enter_at: 1000,
		enter_tag: 'breakout',
		enter: { create_at: 1100, update_at: 1100, filled: 0 }
	});
	assert.equal(events[0].time, 1000);
	assert.deepEqual(events[1], { stage: 'signal', side: 'enter', tag: 'breakout' });
	assert.equal(events[2].time, 1100);
	assert.deepEqual(events[3], { stage: 'fill', side: 'enter' });
	assert.equal(events[9].tag, undefined);
});

test('shows a stored exit request and protection prices without inventing edit times', () => {
	const events = orderLifecycle({
		status: 3,
		exit_at: 2000,
		exit_tag: 'reduce',
		enter: { create_at: 1100, update_at: 1200, filled: 3, average: 100 },
		exit: { create_at: 2100, update_at: 2400, filled: 1, average: 105 },
		info: {
			StopLoss: { price: 98, old: { price: 96 } },
			TakeProfits: { rungs: [{ price: 105 }, { price: 110 }] }
		}
	});
	assert.equal(events[3].time, 1200);
	assert.deepEqual(events[4], { stage: 'stopLoss', prices: [98], previousPrice: 96 });
	assert.deepEqual(events[5].prices, [105, 110]);
	assert.equal(events[6].time, 2000);
	assert.equal(events[7].time, 2100);
	assert.equal(events[8].quantity, 1);
	assert.equal(events[9].tag, undefined);
});

test('exit timestamps overwritten by the simulated fill are shown only as a fill', () => {
	const events = orderLifecycle({
		status: 4,
		exit_at: 2500,
		exit_tag: 'stop_loss',
		exit: { create_at: 2500, update_at: 2500, filled: 3, average: 95 }
	});
	assert.equal(events[6].time, undefined);
	assert.equal(events[7].time, undefined);
	assert.equal(events[8].time, 2500);
	assert.equal(events[9].tag, 'stop_loss');
});

test('backtest lifecycle leaves signal timestamps to recorded signal events', () => {
	const events = orderLifecycle(
		{
			status: 3,
			exit_at: 2000,
			exit_tag: 'reduce',
			exit: { create_at: 2100, update_at: 2400, filled: 1 }
		},
		true
	);
	assert.equal(events[6].time, undefined);
	assert.equal(events[6].tag, 'reduce');
	assert.equal(events[7].time, 2100);
	assert.equal(events[8].time, 2400);
});

test('locates timestamps only inside an available candle', () => {
	const bars = [{ timestamp: 1000 }, { timestamp: 1200 }, { timestamp: 1300 }];
	for (const [time, index] of [
		[999, -1],
		[1000, 0],
		[1099, 0],
		[1100, -1],
		[1200, 1],
		[1300, 2],
		[1400, -1]
	]) {
		assert.equal(eventCandleIndex(bars, time, 100), index);
	}
});

test('uses the separately recorded exit submission when the snapshot has only the fill', () => {
	const order = {
		status: 4,
		exit_at: 2500,
		exit_tag: 'stop_loss',
		exit: { create_at: 2500, update_at: 2500, filled: 3, average: 95 }
	};
	const records = simulatedOrderLifecycle([
		{ kind: 'exit_created', time_ms: 2000 },
		{ kind: 'exit_filled', time_ms: 2500 }
	]);
	const events = mergeOrderLifecycle(order, records);
	assert.deepEqual(
		events.filter((row) => row.side === 'exit' && row.stage === 'submitted'),
		[{ stage: 'submitted', side: 'exit', time: 2000 }]
	);
	assert.equal(events.find((row) => row.stage === 'fill' && row.side === 'exit').quantity, 3);
});

test('keeps untimed venue confirmations and real partial fills in the lifecycle', () => {
	const records = [
		{ stage: 'confirmed', side: 'enter', time: null },
		{ stage: 'partialFill', side: 'enter', time: 1200, quantity: 1 }
	];
	const events = mergeOrderLifecycle({ status: 0 }, records);
	assert.equal(events.find((row) => row.stage === 'confirmed').time, null);
	assert.equal(events.find((row) => row.stage === 'partialFill').quantity, 1);
});

test('keeps recorded submissions without inferring an exit signal timestamp', () => {
	const order = {
		status: 3,
		exit_at: 2000,
		exit_tag: 'reduce',
		exit: { create_at: 2100, update_at: 2400, filled: 1 }
	};
	const recorded = simulatedOrderLifecycle([{ kind: 'exit_created', time_ms: 2100 }]);
	const events = mergeOrderLifecycle(order, recorded, true);
	assert.equal(events.find((row) => row.side === 'exit' && row.stage === 'signal').time, undefined);
	assert.equal(events.find((row) => row.side === 'exit' && row.stage === 'submitted').time, 2100);
});
