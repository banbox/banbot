import assert from 'node:assert/strict';
import test from 'node:test';
import { groupOrderFilter, orderStopMS } from './groupFilter.ts';

const none = { symbol: '', strategy: '', enterTag: '', exitTag: '' };

test('a group row lists only the orders of that group', () => {
	assert.equal(groupOrderFilter(none, 'symbol', 'BNB/USDT:USDT').symbol, 'BNB/USDT:USDT');
	assert.equal(groupOrderFilter(none, 'strategy', 'demo:ma').strategy, 'demo:ma');
	assert.deepEqual(groupOrderFilter({ ...none, symbol: 'A' }, 'enterTag', 'demo:ma:long'), {
		symbol: 'A',
		strategy: 'demo:ma',
		enterTag: 'long',
		exitTag: ''
	});
	assert.equal(groupOrderFilter(none, 'exitTag', 'demo:ma:stop').exitTag, 'stop');
});

test('the order window includes the order that closed last in the group', () => {
	assert.equal(orderStopMS(1000), 1001);
	assert.equal(orderStopMS(0), 0);
});
