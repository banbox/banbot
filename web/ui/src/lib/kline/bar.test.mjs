import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { barToKLine } from './bar.ts';

test('live bars reach the chart as objects with a timestamp', () => {
	assert.deepEqual(barToKLine([1000, 1, 3, 0.5, 2, 7]), {
		timestamp: 1000,
		open: 1,
		high: 3,
		low: 0.5,
		close: 2,
		volume: 7
	});
	// passing the tuples straight to the library threw "Invalid time value" on every push
	const chart = readFileSync(new URL('./Chart.svelte', import.meta.url), 'utf8');
	assert.match(chart, /chartObj\.updateData\(barToKLine\(bar\)\)/);
	assert.doesNotMatch(chart, /getChartStore\(\)\.addData|store\.addData/);
});
