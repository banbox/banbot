import assert from 'node:assert/strict';
import test from 'node:test';
import {
	baseTotal,
	factsText,
	holdings,
	leverageText,
	accountEntryBlocked,
	entryBlockReasons,
	liveAlerts,
	readAccountSnapshot,
	rejectRows
} from './account-snapshot.ts';

const side = (qty, extra = {}) => ({
	qty,
	sellable: 0,
	today: 0,
	yesterday: 0,
	frozen: 0,
	locked: 0,
	cost: 0,
	avg_price: qty ? 10 : null,
	...extra
});

const payload = {
	account: 'acc',
	source: 'execution',
	positions_available: true,
	buckets_known: true,
	base: 'CNY',
	equity: null,
	cash: [
		{
			currency: 'CNY',
			total: 1000,
			free: 900,
			frozen: 100,
			unsettled: 0,
			receivable: 0,
			rate: 1,
			total_base: 1000
		},
		{
			currency: 'USD',
			total: 50,
			free: 50,
			frozen: 0,
			unsettled: 0,
			receivable: 0,
			rate: null,
			total_base: null
		}
	],
	positions: [
		{
			instrument: 'i1',
			symbol: 'A/CNY',
			currency: 'CNY',
			long: side(200, { sellable: 100, today: 100, yesterday: 100 }),
			short: side(0),
			mark: 11,
			unrealized: 200,
			unrealized_base: 200
		},
		{ instrument: 'i2', currency: 'USD', long: side(0), short: side(3), mark: null }
	],
	instruments: { i1: { symbol: 'A/CNY', asset: 'stock', kind: 'spot', market: 'cn', venue: 'sse' } }
};

test('a missing rate keeps the base total unavailable, never 0', () => {
	const snap = readAccountSnapshot(payload);
	assert.deepEqual(baseTotal(snap), { value: null, missing: ['USD'] });
	snap.cash[1].total_base = 55;
	assert.deepEqual(baseTotal(snap), { value: 1055, missing: [] });
	// an empty balance needs no rate
	snap.cash[1].total_base = null;
	snap.cash[1].total = 0;
	assert.equal(baseTotal(snap).value, 1000);
});

test('holdings list each held direction with its instrument facts', () => {
	const rows = holdings(readAccountSnapshot(payload));
	assert.deepEqual(
		rows.map((r) => [r.key, r.direction, r.side.qty]),
		[
			['i1/long', 'long', 200],
			['i2/short', 'short', 3]
		]
	);
	assert.equal(factsText(rows[0].facts), 'stock / spot');
	assert.equal(rows[1].facts, undefined);
	assert.equal(rows[0].position.unrealized_base, 200);
	assert.equal(rows[1].position.mark, null);
});

test('a payload that is not a snapshot is refused', () => {
	assert.equal(readAccountSnapshot(null), null);
	assert.equal(readAccountSnapshot({ code: 500 }), null);
});

test('leverage shows only as a real multiplier', () => {
	assert.equal(leverageText(1), '');
	assert.equal(leverageText(0), '');
	assert.equal(leverageText(undefined), '');
	assert.equal(leverageText(5), '5x');
});

test('alerts: settlement degraded, order guard halted, roll failed', () => {
	assert.deepEqual(liveAlerts(null), []);
	assert.deepEqual(
		liveAlerts({ settlement: { degraded: false }, order_halt: { halted: false } }),
		[]
	);
	const alerts = liveAlerts({
		settlement: { degraded: true, robot: { Degraded: true, Event: 'div-1', Cause: 'timeout' } },
		order_halt: { halted: true, since_ms: 5, limit: 30, window_ms: 60000 },
		roll_failures: [{ from: 'IF2501', to: 'IF2502', strategy: 's', reason: 'not_tradable' }]
	});
	assert.deepEqual(
		alerts.map((a) => [a.kind, a.detail]),
		[
			['settlement', 'div-1: timeout'],
			['order_halt', '30/60s'],
			['roll_failed', 'IF2501 -> IF2502 (s): not_tradable']
		]
	);
	// the Hub's own record alone degrades too
	assert.equal(
		liveAlerts({ settlement: { degraded: true, hub: { Degraded: true } } })[0].kind,
		'settlement'
	);
});

test('a frozen account or closed gate blocks entries and the freeze is alerted', () => {
	assert.equal(accountEntryBlocked(null), false);
	assert.equal(
		accountEntryBlocked({ risk_frozen: false, entry_gate: { allow_open: true } }),
		false
	);
	assert.equal(accountEntryBlocked({ risk_frozen: true }), true);
	assert.equal(accountEntryBlocked({ entry_gate: { allow_open: false } }), true);
	assert.equal(accountEntryBlocked({ order_halt: { halted: true } }), true);
	assert.equal(liveAlerts({ risk_frozen: true })[0].kind, 'risk_frozen');
});

test('rejection counts are sorted and invalid counts dropped', () => {
	assert.deepEqual(rejectRows({ no_short: 2, below_lot: 5, x: 0, y: 'a' }), [
		{ code: 'below_lot', count: 5 },
		{ code: 'no_short', count: 2 }
	]);
	assert.deepEqual(rejectRows(undefined), []);
});

test('an unready or read-only account is reported as blocked, with its reasons', () => {
	assert.equal(accountEntryBlocked({ risk_frozen: false, account_ready: false }), true);
	assert.deepEqual(entryBlockReasons({ account_ready: false, no_trade: true }), [
		'no_trade',
		'account_not_ready'
	]);
	assert.deepEqual(
		entryBlockReasons({
			order_halt: { halted: true },
			entry_gate: {
				allow_open: false,
				reasons: [{ code: 'order_rate_halt' }, { code: 'loss_stop' }]
			}
		}),
		['order_rate_halt', 'loss_stop']
	);
	assert.deepEqual(entryBlockReasons({ account_ready: true }), []);
});

test('lost exit orders are listed newest first', () => {
	const alerts = liveAlerts({
		exit_alerts: [
			{ instrument: 'A', strategy: 's', code: 'venue_canceled', at_ms: 1 },
			{ instrument: 'B', strategy: 's', code: 'venue_refused', at_ms: 2 }
		]
	});
	assert.deepEqual(
		alerts.map((a) => [a.kind, a.sinceMS]),
		[
			['exit_lost', 2],
			['exit_lost', 1]
		]
	);
});
