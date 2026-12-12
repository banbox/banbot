import assert from 'node:assert/strict';
import test from 'node:test';
import { canCompareResults, comparisonIDs } from './comparison.ts';

test('direct comparison accepts two to eight distinct positive int64 IDs in order', () => {
	assert.equal(comparisonIDs(' 3, +001 '), '3,1');
	assert.equal(comparisonIDs('9223372036854775807,2'), '9223372036854775807,2');
	assert.equal(comparisonIDs('1,2,3,4,5,6,7,8'), '1,2,3,4,5,6,7,8');
	for (const input of [
		'',
		'1',
		'1,01',
		'1,0',
		'1,-2',
		'1,2.0',
		'1,9223372036854775808',
		'1,2,3,4,5,6,7,8,9'
	]) {
		assert.equal(comparisonIDs(input), null, input);
	}
});

test('result comparison is available for exactly two completed tasks', () => {
	const tasks = (...statuses) => statuses.map((status) => ({ status }));
	assert.equal(canCompareResults(tasks(3, 3)), true);
	for (const selection of [tasks(3), tasks(3, 1), tasks(3, 4), tasks(3, 5), tasks(3, 3, 3)]) {
		assert.equal(canCompareResults(selection), false);
	}
});
