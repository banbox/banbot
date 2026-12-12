import assert from 'node:assert/strict';
import test from 'node:test';
import { readInspectionResult, resolveInspectionAccount } from './inspect.ts';

const active = {
	id: 'other-paper',
	url: 'https://other.example',
	account: 'paper',
	token: 'other-token'
};
const linked = {
	id: 'linked-paper',
	url: 'https://bot.example/',
	account: 'paper + 金',
	token: 'linked-token'
};
const inspectionPage = new URL('https://bot.example/dash/inspect/');

test('unparameterized inspection opens the active account', () => {
	assert.equal(resolveInspectionAccount(inspectionPage, active, [linked]), active);
});

test('an encoded alert account resolves to the exact registration on the link origin', () => {
	const url = new URL(inspectionPage);
	url.searchParams.set('account', linked.account);
	const otherRobot = { ...linked, url: 'https://other.example' };
	const sameHostOtherPort = { ...linked, url: 'https://bot.example:444' };
	const wrongCase = { ...linked, account: 'Paper + 金' };
	assert.equal(
		resolveInspectionAccount(url, active, [otherRobot, sameHostOtherPort, wrongCase, linked]),
		linked
	);
	assert.equal(
		resolveInspectionAccount(url, active, [otherRobot, sameHostOtherPort, wrongCase]),
		undefined
	);
	assert.equal(resolveInspectionAccount(url, linked, []), undefined);
	assert.equal(resolveInspectionAccount(url, active, [{ ...linked, token: '' }]), undefined);
	assert.equal(
		resolveInspectionAccount(url, active, [{ ...linked, url: 'https://bot.example/proxy' }]),
		undefined
	);
});

test('empty and ambiguous account queries never fall back to the active account', () => {
	for (const query of ['?account=', '?account=paper&account=other']) {
		const url = new URL(query, inspectionPage);
		assert.equal(resolveInspectionAccount(url, active, [active, linked]), undefined);
	}
});

const report = {
	node: 'node-1',
	account: 'paper',
	snapshot_at: '2026-12-05T10:30:00Z',
	findings: [{ code: 'market_stale', count: 1, path: '/dash/exec' }],
	unavailable: [{ code: 'data_gap', count: 2, path: '/dash/series' }]
};

function read(overrides = {}, account = 'paper') {
	return readInspectionResult(
		{ code: 200, available: true, report: { ...report, ...overrides } },
		account
	);
}

test('keeps findings and unavailable checks separate with their snapshot context', () => {
	assert.deepEqual(read(), { state: 'report', report });
	const unavailable = [{ code: 'node_unreachable', count: 1, path: '/dash/inspect' }];
	assert.deepEqual(read({ unavailable }), { state: 'report', report: { ...report, unavailable } });
});

test('distinguishes an absent snapshot, an empty snapshot and a request error', () => {
	assert.deepEqual(readInspectionResult({ code: 200, available: false }, 'paper'), {
		state: 'unavailable'
	});
	assert.deepEqual(read({ findings: null, unavailable: [] }), {
		state: 'report',
		report: { ...report, findings: [], unavailable: [] }
	});
	assert.deepEqual(readInspectionResult({ code: 503, available: false }, 'paper'), {
		state: 'error'
	});
});

test('accepts an optional plain-text summary and caps it at 1024 string units', () => {
	const summary = '<b>Market data</b>\n行情';
	assert.deepEqual(read({ summary }), { state: 'report', report: { ...report, summary } });
	const long = '行情'.repeat(600);
	assert.deepEqual(read({ summary: long }), {
		state: 'report',
		report: { ...report, summary: long.slice(0, 1024) }
	});
	for (const summary of [null, { content: 'text' }, ' \n']) {
		assert.deepEqual(read({ summary }), { state: 'report', report });
	}
});

test('rejects mismatched accounts and incomplete or invalid reports', () => {
	assert.deepEqual(read({}, 'other'), { state: 'error' });
	for (const override of [
		{ node: '' },
		{ snapshot_at: 'invalid' },
		{ unavailable: undefined },
		{ findings: [{ code: 'market_stale', count: -1 }] }
	]) {
		assert.deepEqual(read(override), { state: 'error' });
	}
});

test('retains findings but drops links outside the exact dashboard route allowlist', () => {
	for (const path of [
		'https://example.com/dash/exec',
		'//example.com',
		'javascript:alert(1)',
		'/dash/exec?account=other',
		'/dash/exec#x',
		'/dash/exec/../log',
		'/dash/exec/',
		'/dash/setting'
	]) {
		const item = { code: 'market_stale', count: 1, path };
		assert.deepEqual(read({ findings: [item], unavailable: [item] }), {
			state: 'report',
			report: {
				...report,
				findings: [{ ...item, path: undefined }],
				unavailable: [{ ...item, path: undefined }]
			}
		});
	}
});
