import assert from 'node:assert/strict';
import test from 'node:test';
import { closeAmount } from './close-amount.ts';

test('100% is exactly the position, even past five decimals', () => {
	for (const total of [0.000006, 1.23456789, 12345.000000015, 3e-8]) {
		assert.equal(closeAmount(total, 100), total);
	}
});

test('a part never exceeds the position and keeps its precision', () => {
	assert.equal(closeAmount(0.000006, 50), 0.000003);
	assert.equal(closeAmount(0.000015, 50), 0.000007);
	assert.equal(closeAmount(3e-8, 99), 2e-8);
	assert.equal(closeAmount(0.3, 50), 0.1); // the position trades in tenths
	assert.equal(closeAmount(0.6, 50), 0.3);
	assert.equal(closeAmount(10, 25), 2);
	assert.equal(closeAmount(1.5, 0), 0);
});
