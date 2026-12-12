import assert from 'node:assert/strict';
import test from 'node:test';
import { candleMarks, fillDelays, readSignalPage } from './signals.ts';

const signal = {
	kind: 'signal',
	symbol: 'BTC/USDT',
	timeframe: '1m',
	account: 'demo',
	strategy: 'breakout',
	action: 'entry',
	direction: 'long',
	reason: 'breakout',
	status: 'accepted',
	time_ms: 61_000,
	bar_ms: 1_000,
	order_ids: ['order-1']
};

test('preserves opaque cursors and distinguishes old reports from broken responses', () => {
	const cursor = '900719925474099312345';
	assert.equal(
		readSignalPage({ code: 200, available: true, records: [signal], next_cursor: cursor })
			.next_cursor,
		cursor
	);
	assert.equal(readSignalPage({ code: 200, available: false, records: [] }).available, false);
	for (const response of [
		{ code: 404 },
		{ code: 200, records: [] },
		{ code: 200, available: true, records: [], next_cursor: Number(cursor) },
		{ code: 200, available: true, records: [], next_cursor: cursor }
	]) {
		assert.throws(() => readSignalPage(response, cursor));
	}
});

test('matches the earliest subsequent fill across pages using scoped order IDs', () => {
	const fill = { ...signal, kind: 'fill', status: undefined, time_ms: 62_000 };
	const noOrder = { ...signal, order_ids: [] };
	const rejected = { ...signal, status: 'rejected' };
	const firstPage = [
		signal,
		noOrder,
		rejected,
		{ ...fill, action: 'exit' },
		{ ...fill, account: 'other' },
		{ ...fill, time_ms: 60_999 },
		{ ...fill, timeframe: '5m' },
		{ ...fill, symbol: 'ETH/USDT' }
	];
	assert.equal(fillDelays(firstPage).size, 0);
	const delays = fillDelays([...firstPage, { ...fill, time_ms: 63_000 }, fill]);
	assert.deepEqual([...delays], [[signal, 1_000]]);
	assert.equal(fillDelays([signal, { ...fill, time_ms: signal.time_ms }]).get(signal), 0);
});

test('marks the recorded signal bar and only fills within available half-open candles', () => {
	const bars = [
		{ timestamp: 1_000, high: 10, low: 5 },
		{ timestamp: 121_000, high: 15, low: 8 }
	];
	const fill = { ...signal, kind: 'fill', status: undefined };
	const rows = [
		signal,
		{ ...signal, status: 'rejected' },
		{ ...signal, bar_ms: undefined },
		fill,
		{ ...fill, time_ms: 120_999 },
		{ ...fill, time_ms: 121_000 },
		{ ...fill, time_ms: 122_000 },
		{ ...fill, time_ms: 181_000 }
	];
	assert.deepEqual(candleMarks(rows, bars, 60_000), [
		{ kind: 'signal', timestamp: 1_000, value: 10, count: 2, rejected: 1 },
		{ kind: 'fill', timestamp: 121_000, value: 8, count: 2, rejected: 0 }
	]);
});

test('an exit fill must carry the exit signal tag as well as its order ID', () => {
	const exit = { ...signal, action: 'exit', reason: 'reduce' };
	const close = { ...exit, kind: 'fill', status: undefined, time_ms: 62_000 };
	assert.equal(fillDelays([exit, { ...close, reason: 'bot_stop' }]).has(exit), false);
	assert.equal(
		fillDelays([exit, { ...close, reason: 'bot_stop' }, { ...close, time_ms: 64_000 }]).get(exit),
		3_000
	);
});
