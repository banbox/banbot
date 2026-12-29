import assert from 'node:assert/strict';
import test from 'node:test';
import { rangeKey } from './coverage.ts';

test('a data range and a gap of one series get different keys', () => {
	const row = { sid: 1, table: 'bar_crypto_1d', timeframe: '1d', has_data: true, start_ms: 10 };
	assert.notEqual(rangeKey(row), rangeKey({ ...row, has_data: false, start_ms: 0 }));
});
