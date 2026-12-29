import assert from 'node:assert/strict';
import test from 'node:test';
import { tabUrl } from './tab-url.ts';

test('switching back to the default tab removes the query written before', () => {
	const orders = tabUrl('http://x/backtest/item?id=1', 'orders', 'overview');
	assert.equal(orders.search, '?id=1&tab=orders');
	assert.equal(tabUrl(orders.href, 'overview', 'overview').search, '?id=1');
});

test('an address that already shows the tab is left alone', () => {
	assert.equal(tabUrl('http://x/b?id=1', 'overview', 'overview'), undefined);
	assert.equal(tabUrl('http://x/b?id=1&tab=logs', 'logs', 'overview'), undefined);
});
