import assert from 'node:assert/strict';
import test from 'node:test';
import { equityLines, hasDays, readStrategyEquity } from './strategy-equity.ts';

const block = {
	schema_version: 1,
	currency: 'USDT',
	initial: 1000,
	dates: [86400000, 172800000, 259200000],
	equity: [1010, 1005, 1030],
	strategies: {
		series: { b: [1, 2, 3], a: [8, 2, 25] },
		unattributed: [1, 1, 2]
	},
	markets: { series: { spot: [9, 4, 28] }, unattributed: [1, 1, 2] },
	sum_rule: 'rule'
};

test('a report without the block, or with another schema, has no view', () => {
	assert.equal(readStrategyEquity(undefined), null);
	assert.equal(readStrategyEquity(null), null);
	assert.equal(readStrategyEquity({ ...block, schema_version: 2 }), null);
	assert.equal(readStrategyEquity({ ...block, equity: [1, 2] }), null);
});

test('an empty block has no days and no lines to draw', () => {
	const view = readStrategyEquity({
		schema_version: 1,
		currency: '',
		initial: 0,
		dates: null,
		equity: null,
		strategies: { series: {}, unattributed: null },
		markets: { series: {}, unattributed: null },
		sum_rule: ''
	});
	assert.ok(view);
	assert.equal(hasDays(view), false);
});

test('lines: account change, series by final magnitude, then the unattributed remainder', () => {
	const view = readStrategyEquity(block);
	const lines = equityLines(view, 'strategies', { account: 'acct', unattributed: 'rest' });
	assert.deepEqual(
		lines.map((l) => l.label),
		['acct', 'a', 'b', 'rest']
	);
	assert.deepEqual(
		lines[0].points.map((p) => p[1]),
		[10, 5, 30]
	);
	assert.deepEqual(lines[1].points[2], [259200000, 25]);
	const markets = equityLines(view, 'markets', { account: 'acct', unattributed: 'rest' });
	assert.deepEqual(
		markets.map((l) => l.label),
		['acct', 'spot', 'rest']
	);
});
