import assert from 'node:assert/strict';
import test from 'node:test';
import { fmtSpan } from './duration.ts';

const units = { days: ' days', hours: ' hours', mins: ' mins' };

test('short segments are not rounded up to a day', () => {
	assert.equal(fmtSpan(15 * 60, units), '15 mins');
	assert.equal(fmtSpan(30, units), '30s');
});

test('two largest units', () => {
	assert.equal(fmtSpan(2 * 3600 + 30 * 60, units), '2 hours 30 mins');
	assert.equal(fmtSpan(86400, units), '1 days');
	assert.equal(fmtSpan(45 * 86400 + 3 * 3600 + 60, units), '45 days 3 hours');
	assert.equal(fmtSpan(86400 + 300, units), '1 days');
});
