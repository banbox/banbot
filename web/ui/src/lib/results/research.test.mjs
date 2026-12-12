import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
	benchmarkCSV,
	drawdownPoints,
	equityPoints,
	inputMatch,
	normalizeWindow,
	returnPoints
} from './research.ts';
import { dataSearch, dataSelection, trialSearch } from '../backtest/research.ts';

test('chart equity uses UTC and preserves real zero values', () => {
	const points = equityPoints({
		plots: { labels: ['2024-01-01 01:00:00', '2024-01-01 02:00:00'], real: [10, 0] }
	});
	assert.deepEqual(points, [
		[Date.UTC(2024, 0, 1, 1), 10],
		[Date.UTC(2024, 0, 1, 2), 0]
	]);
	assert.deepEqual(returnPoints(points), [
		[points[0][0], 0],
		[points[1][0], -100]
	]);
	assert.deepEqual(
		equityPoints({ plots: { labels: ['malformed'], real: [1] }, dailyEquity: points }),
		points
	);
});

test('sampled drawdown tracks the running high', () => {
	assert.deepEqual(
		drawdownPoints([
			[1, 100],
			[2, 200],
			[3, 150],
			[4, 240],
			[5, 0]
		]),
		[
			[1, 0],
			[2, 0],
			[3, -25],
			[4, 0],
			[5, -100]
		]
	);
});

test('shared time selection is ordered, bounded and non-empty', () => {
	assert.deepEqual(normalizeWindow([100, 200], 170.4, 70), [100, 170]);
	assert.equal(normalizeWindow([100, 200], 210, 200), null);
	assert.equal(normalizeWindow([100, 200], 150, NaN), null);
});

test('missing snapshot fingerprints cannot establish equality', () => {
	assert.equal(inputMatch('sha256:1', null), null);
	assert.equal(inputMatch(null, undefined), null);
	assert.equal(inputMatch('sha256:1', 'sha256:1'), true);
	assert.equal(inputMatch('sha256:1', 'sha256:2'), false);
});

test('benchmark CSV exports UTC times and quotes symbol identity', () => {
	assert.equal(
		benchmarkCSV({
			symbol: '=A"B',
			venue: 'ex',
			market: 'spot',
			points: [
				[0, 0],
				[86400000, 2.5]
			]
		}),
		'time_utc,exchange,market,symbol,buy_hold_return_pct\n1970-01-01T00:00:00.000Z,"ex","spot","\'=A""B",0\n' +
			'1970-01-02T00:00:00.000Z,"ex","spot","\'=A""B",2.5\n'
	);
});

test('links preserve the selected identity, interval and trial', () => {
	const selection = { sid: 1, timeframe: '1d', start_ms: 100, end_ms: 200 };
	assert.deepEqual(dataSelection(new URLSearchParams(dataSearch(selection))), selection);
	assert.equal(dataSelection(new URLSearchParams(dataSearch({ ...selection, end_ms: 100 }))), null);
	assert.equal(new URLSearchParams(trialSearch(42, 'trial + A')).get('trial'), 'trial + A');
});
