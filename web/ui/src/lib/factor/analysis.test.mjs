import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
	count,
	duration,
	labelsOf,
	navLines,
	num,
	pct,
	pvalue,
	quantileColors,
	quantileCount,
	retentionPoints,
	tone
} from './analysis.ts';

test('nulls and non-finite numbers are a dash, never 0', () => {
	for (const value of [null, undefined, NaN, Infinity]) {
		assert.equal(num(value), '-');
		assert.equal(pct(value), '-');
		assert.equal(pvalue(value), '-');
		assert.equal(count(value), '-');
		assert.equal(duration(value), '-');
	}
	assert.equal(num(0, 2), '0.00');
	assert.equal(pct(0.1234), '12.34%');
	assert.equal(pvalue(0.00001), '<0.0001');
	assert.equal(pvalue(0.0312), '0.0312');
	assert.equal(pvalue(0), '0.0000');
});

test('duration reads the horizon in the largest whole unit', () => {
	assert.equal(duration(3_600_000), '1h');
	assert.equal(duration(90_000), '1.5m');
	assert.equal(duration(0), '-');
	assert.equal(duration(500), '500ms');
});

test('tone leaves null and zero neutral', () => {
	assert.equal(tone(null), '');
	assert.equal(tone(0), '');
	assert.equal(tone(0.1), 'up');
	assert.equal(tone(-0.1), 'down');
});

const layers = {
	quantiles: 3,
	periods: 2,
	decision_times: [100, 200],
	end_times: [150, 250],
	layers: [
		{ layer: 'q1', gross_nav: [1, 1.1, 1.2], net_nav: [1, 1.05, null] },
		{ layer: 'long_short', gross_nav: [1, 1, 1], net_nav: [1, 0.99, 0.98] }
	]
};

test('nav lines start at the first decision and end at each period end; gaps are skipped', () => {
	const [q1, ls] = navLines(layers, 'net');
	assert.equal(q1.label, 'Q1');
	assert.deepEqual(q1.points, [
		[100, 1],
		[150, 1.05]
	]);
	assert.equal(ls.longShort, true);
	assert.deepEqual(ls.points, [
		[100, 1],
		[150, 0.99],
		[250, 0.98]
	]);
	assert.deepEqual(navLines(layers, 'gross')[0].points.at(-1), [250, 1.2]);
	assert.deepEqual(navLines(null, 'net'), []);
});

test('quantile colors are an ordered lightness ramp of one hue', () => {
	for (const dark of [false, true]) {
		const lightness = quantileColors(5, dark).map((c) => Number(/oklch\(([\d.]+)/.exec(c)[1]));
		const sorted = [...lightness].sort((a, b) => (dark ? a - b : b - a));
		assert.deepEqual(lightness, sorted);
		assert.equal(new Set(lightness).size, 5);
	}
	assert.equal(quantileColors(1, false).length, 1);
	assert.deepEqual(quantileColors(0, false), []);
});

test('quantile count follows the data and column labels are listed', () => {
	const strategy = {
		columns: [
			{ column: 'a', labels: [{ label: 'r1', quantile_means: [1, 2, 3, 4, 5, 6, 7] }] },
			{ column: 'b', labels: null }
		]
	};
	assert.equal(quantileCount(strategy), 7);
	assert.equal(quantileCount(undefined), 0);
	assert.equal(labelsOf(strategy, 'a').length, 1);
	assert.equal(labelsOf(strategy, 'b').length, 0);
	assert.equal(labelsOf(strategy, 'missing').length, 0);
});

test('retention keeps only lags that have a value', () => {
	const curve = {
		points: [
			{ lag: 0, retention: 1 },
			{ lag: 1, retention: null },
			{ lag: 2, retention: 0.4 }
		]
	};
	assert.deepEqual(retentionPoints(curve), [
		[0, 1],
		[2, 0.4]
	]);
	assert.deepEqual(retentionPoints(undefined), []);
});
