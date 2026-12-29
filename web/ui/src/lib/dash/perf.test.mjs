import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import {
	canCheckPair,
	fmtHold,
	fmtProfitFactor,
	fmtWinRate,
	pairFilter,
	perfDurations,
	perfTotals
} from './perf.ts';

test('totals are the backend total, zero without one', () => {
	assert.deepEqual(perfTotals({ profitSum: 12.5, winNum: 3, closeNum: 5, winRate: 0.6 }), {
		profitSum: 12.5,
		winNum: 3,
		closeNum: 5,
		winRate: 0.6
	});
	assert.deepEqual(perfTotals(null), { profitSum: 0, winNum: 0, closeNum: 0, winRate: 0 });
	assert.deepEqual(perfTotals(undefined), { profitSum: 0, winNum: 0, closeNum: 0, winRate: 0 });
});

test('the win rate shown is the backend value, not winNum / closeNum', () => {
	// deliberately inconsistent inputs: a recomputation would give 20%
	assert.equal(fmtWinRate({ winNum: 1, closeNum: 5, winRate: 0.5 }), '50%');
	assert.equal(fmtWinRate({ winNum: 3, closeNum: 5, winRate: 0.6 }, 1), '60.0%');
	assert.equal(fmtWinRate({ winNum: 0, closeNum: 0, winRate: 0 }), '-');
});

test('durations are the backend mean hold seconds', () => {
	assert.deepEqual(perfDurations({ wins: 90, draws: 0, losses: 7200 }), {
		wins: 90,
		draws: 0,
		losses: 7200
	});
	assert.deepEqual(perfDurations(null), { wins: 0, draws: 0, losses: 0 });
	assert.equal(fmtHold(0), '-');
	assert.equal(fmtHold(3660), '01:01');
	assert.equal(fmtHold(86400 * 2 + 3600 * 5 + 60 * 7), '2d 05:07');
});

test('the performance page does not recompute statistics', () => {
	const page = readFileSync(
		new URL('../../routes/dash/perf/+page.svelte', import.meta.url),
		'utf8'
	);
	assert.doesNotMatch(page, /winNum\s*\/\s*\w+\.?closeNum/);
	assert.doesNotMatch(page, /totals\.wins|totals\.closed/);
	assert.match(page, /rsp\.total/);
});

test('a partial pair selection is limited, selecting all is not', () => {
	assert.equal(pairFilter(150, 150), 'all');
	assert.equal(pairFilter(0, 150), 'none');
	assert.equal(pairFilter(100, 150), 'some');
	assert.equal(pairFilter(149, 150), 'too_many');
	assert.equal(pairFilter(0, 0), 'all');
	assert.equal(canCheckPair(99, 150), true);
	assert.equal(canCheckPair(100, 150), false);
	assert.equal(canCheckPair(149, 150), true);
});

test('a profit factor without any loss is infinite, not a huge number', () => {
	assert.equal(fmtProfitFactor(null, 2), '∞');
	assert.equal(fmtProfitFactor(null, 0), '-');
	assert.equal(fmtProfitFactor(1.8, 9), '1.80');
	assert.equal(fmtProfitFactor(0, 0), '0.00');
});
