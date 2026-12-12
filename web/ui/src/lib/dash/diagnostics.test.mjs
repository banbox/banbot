import assert from 'node:assert/strict';
import test from 'node:test';
import {
	diagnosticFailure,
	diagnosticHref,
	diagnosticScope,
	linkedOrderDiagnostics,
	matchesDiagnosticScope,
	orderDiagnostics,
	readDiagnostics
} from './diagnostics.ts';
import { filterAudit, filterDiagnosticLogs } from './diagnostic-evidence.ts';

test('round trips an encoded selection while pinning an enrolled node and exact account', () => {
	const scope = {
		url: 'https://paper.example.test/dashboard',
		account: 'sim&test',
		token: 'secret'
	};
	const selection = {
		pair: 'BTC/USDT:USDT',
		strategy: 'mean+a#b',
		tf: '5m',
		sid: 3,
		order_id: '1201',
		start_ms: 1_800_000_000_000,
		end_ms: 1_800_000_100_000
	};
	const url = new URL(diagnosticHref('audit', scope, selection), 'https://ui.example.test');
	assert.equal(url.pathname, '/dash/audit');
	assert.deepEqual(readDiagnostics(url.searchParams), selection);
	assert.equal(matchesDiagnosticScope(diagnosticScope(url.searchParams), scope), true);
	assert.equal(
		matchesDiagnosticScope(diagnosticScope(url.searchParams), { ...scope, account: 'different' }),
		false
	);
	assert.equal(
		matchesDiagnosticScope(diagnosticScope(url.searchParams), {
			...scope,
			url: 'https://other.example'
		}),
		false
	);
	assert.ok(!url.href.includes(scope.token));
});

test('does not navigate to injected paths or reuse a malformed account locator', () => {
	const scope = { url: 'https://user:password@test.invalid?token=secret', account: 'a' };
	const url = new URL(
		diagnosticHref('log', scope, { pair: '../../logs;$(id)&node=//evil.example' }),
		'https://safe.example'
	);
	assert.equal(url.origin, 'https://safe.example');
	assert.equal(url.pathname, '/dash/log');
	assert.equal(url.searchParams.get('node'), '');
	assert.ok(!url.href.includes('password') && !url.href.includes('secret'));
	assert.equal(matchesDiagnosticScope(diagnosticScope(url.searchParams), scope), false);
	assert.equal(
		readDiagnostics(new URLSearchParams('order_id=../7&sid=-1&start_ms=150&end_ms=100')).order_id,
		undefined
	);
	assert.equal(readDiagnostics(new URLSearchParams('sid=9007199254740993')).sid, undefined);
});

test('uses half-open evidence windows and exact order IDs for audit', () => {
	const records = [
		{ time_ms: 9, order_id: 1 },
		{ time_ms: 10, order_id: 1 },
		{ time_ms: 11, order_id: 13 },
		{ time_ms: 12 }
	];
	assert.deepEqual(filterAudit(records, { start_ms: 10, end_ms: 12, order_id: '1' }), [records[1]]);
	assert.deepEqual(filterAudit(records, { start_ms: 10, end_ms: 12 }), records.slice(1, 3));
	assert.deepEqual(filterAudit(records, { pair: 'ETH/USDT' }), []);
});

test('matches a literal symbol or a labeled order ID within log time bounds', () => {
	const start_ms = Date.parse('2026-12-05T12:00:00Z');
	const end_ms = start_ms + 2_000;
	const matches = [
		'2026/12/05 12:00:00.000 INFO order_id=12',
		'2026/12/05 07:00:01.000 -05:00 INFO A+/USDT'
	];
	const logs = [
		'2026/12/05 11:59:59.999 INFO order_id=12',
		...matches,
		'2026/12/05 12:00:01.100 INFO order_id=123',
		'2026/12/05 12:00:02.000 INFO A+/USDT',
		'unstructured order_id=12'
	].join('\n');
	assert.equal(
		filterDiagnosticLogs(logs, { start_ms, end_ms, pair: 'A+/USDT', order_id: '12' }),
		matches.join('\n')
	);
});

test('distinguishes permissions from node transport errors and pads the open order window', () => {
	assert.equal(diagnosticFailure(403), 'permission');
	assert.equal(diagnosticFailure(400, 'GET [no response] fetch failed'), 'offline');
	assert.equal(diagnosticFailure(400, 'bad request'), 'failure');
	const order = {
		id: 12,
		symbol: 'A/B',
		timeframe: '1m',
		strategy: 's',
		sid: 1,
		enter_at: 1_000_000,
		exit_at: 0
	};
	assert.deepEqual(orderDiagnostics(order, 1_100_000), {
		order_id: '12',
		pair: 'A/B',
		tf: '1m',
		strategy: 's',
		sid: 1,
		start_ms: 700_000,
		end_ms: 1_400_000
	});
	assert.equal(
		linkedOrderDiagnostics(order, { order_id: '12', start_ms: 800_000 }).start_ms,
		800_000
	);
	assert.equal(
		linkedOrderDiagnostics(order, { order_id: '13', start_ms: 800_000 }).start_ms,
		700_000
	);
});
