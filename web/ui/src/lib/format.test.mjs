import assert from 'node:assert/strict';
import test from 'node:test';
import { fmtMoney, fmtNum, fmtOrderDrawdown, fmtPct, fmtPnl, moneyDigits } from './format.ts';

test('fmtNum groups thousands, trims zeros and is safe for NaN/Infinity/empty', () => {
	assert.equal(fmtNum(1234567.891), '1,234,567.89');
	assert.equal(fmtNum(1234.5), '1,234.5');
	assert.equal(fmtNum(0), '0');
	assert.equal(fmtNum(-0.001), '0');
	assert.equal(fmtNum(NaN), '-');
	assert.equal(fmtNum(Infinity), '-');
	assert.equal(fmtNum(null, { fallback: '--' }), '--');
	assert.equal(fmtNum('', {}), '-');
	assert.equal(fmtNum('12.5'), '12.5');
	assert.equal(fmtNum(1500, { compact: true, digits: 1 }), '1.5K');
	assert.equal(fmtNum(2_500_000, { compact: true }), '2.5M');
	assert.equal(fmtNum(5, { sign: true }), '+5');
	assert.equal(fmtNum(1e22, { digits: 0 }), '10,000,000,000,000,000,000,000');
});

test('fmtPct treats the input as a ratio unless percent is set', () => {
	assert.equal(fmtPct(0.12345), '12.35%');
	assert.equal(fmtPct(0.5, 2, { fixed: true }), '50.00%');
	assert.equal(fmtPct(12.3, 1, { percent: true }), '12.3%');
	assert.equal(fmtPct(0.01, 1, { sign: true }), '+1%');
	assert.equal(fmtPct(NaN), '-');
	assert.equal(fmtPct(undefined, 2, { fallback: 'n/a' }), 'n/a');
});

test('fmtMoney keeps fixed decimals and appends the unit', () => {
	assert.equal(fmtMoney(1234.5), '1,234.50');
	assert.equal(fmtMoney(1234.5, { unit: 'USDT' }), '1,234.50 USDT');
	assert.equal(fmtMoney(-0.004), '0.00');
	assert.equal(fmtMoney(Infinity, { unit: 'USDT' }), '-');
	assert.equal(fmtMoney(1.5, { fixed: false }), '1.5');
});

test('fmtPnl returns a rise/fall class only for non-zero values', () => {
	assert.deepEqual(fmtPnl(12.3456), { text: '+12.35', cls: 'up' });
	assert.deepEqual(fmtPnl(-3), { text: '-3.00', cls: 'down' });
	assert.deepEqual(fmtPnl(0), { text: '0.00', cls: '' });
	assert.deepEqual(fmtPnl(-0.001), { text: '0.00', cls: '' });
	assert.deepEqual(fmtPnl(NaN), { text: '-', cls: '' });
});

test('fmtOrderDrawdown shows an amount when negative and a ratio otherwise', () => {
	assert.equal(fmtOrderDrawdown(-2.3947134), '-2.39');
	assert.equal(fmtOrderDrawdown(0.25), '25%');
	assert.equal(fmtOrderDrawdown(0), '0%');
	assert.equal(fmtOrderDrawdown(undefined), '-');
});

test('moneyDigits keeps cents for fiat and stablecoins, and coin precision for coin-margined settlement', () => {
	assert.equal(moneyDigits('USDT'), 2);
	assert.equal(moneyDigits('usd'), 2);
	assert.equal(moneyDigits(''), 2);
	assert.equal(moneyDigits(undefined), 2);
	assert.equal(moneyDigits('BTC'), 8);
});
