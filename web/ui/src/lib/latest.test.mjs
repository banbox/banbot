import assert from 'node:assert/strict';
import test from 'node:test';
import { latestOnly } from './latest.ts';

test('only the most recently started request is current', () => {
	const start = latestOnly();
	const older = start();
	assert.equal(older(), true);
	const newer = start();
	assert.equal(older(), false);
	assert.equal(newer(), true);
});
