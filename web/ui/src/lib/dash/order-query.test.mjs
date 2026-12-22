import assert from 'node:assert/strict';
import test from 'node:test';
import { needsOrderRefresh, orderPageQuery } from './order-query.ts';

const applied = { side: 'long', symbol: undefined, limit: 15, cursor: undefined };
const draft = { side: 'long', symbol: 'ETH/USDT:USDT' };

test('page 1 applies the edited form', () => {
	const query = orderPageQuery(applied, draft, 1, 15, '');
	assert.equal(query.symbol, 'ETH/USDT:USDT');
	assert.equal(query.cursor, undefined);
});

test('later pages keep the filters their cursor belongs to', () => {
	assert.deepEqual(orderPageQuery(applied, draft, 2, 30, 'c1'), {
		side: 'long',
		symbol: undefined,
		limit: 30,
		cursor: 'c1'
	});
});

test('the first event run does not repeat a load already issued', () => {
	assert.equal(needsOrderRefresh(true, true), false);
	assert.equal(needsOrderRefresh(true, false), true);
	assert.equal(needsOrderRefresh(false, true), true);
});
