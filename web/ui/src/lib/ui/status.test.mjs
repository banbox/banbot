import assert from 'node:assert/strict';
import { test } from 'node:test';
import { normalizeStatus } from './status.ts';

test('a canceled order is not reported as idle', () => {
	assert.equal(normalizeStatus('canceled'), 'canceled');
	assert.equal(normalizeStatus('Cancelled'), 'canceled');
	assert.equal(normalizeStatus('idle'), 'idle');
});
