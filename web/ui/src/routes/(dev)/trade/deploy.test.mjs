import assert from 'node:assert/strict';
import test from 'node:test';
import {
	canStop,
	dashboardHref,
	isActive,
	marketAccounts,
	marketsReady,
	preselection,
	previewRequest
} from './deploy.ts';

test('deployment links preselect strategies, backtests, and existing optimization handoffs', () => {
	const preset = (query) => preselection(new URLSearchParams(query));
	assert.deepEqual(preset('strategy=factor%3Amomentum'), {
		source: 'strategy',
		strategy: 'factor:momentum',
		taskId: undefined,
		trial: ''
	});
	assert.deepEqual(preset('source=backtest&id=42'), {
		source: 'backtest',
		strategy: '',
		taskId: 42,
		trial: ''
	});
	assert.deepEqual(preset('optimization=51&trial=group%2F1'), {
		source: 'trial',
		strategy: '',
		taskId: 51,
		trial: 'group/1'
	});
	assert.deepEqual(preset('source=trial&task_id=12&trial=5'), {
		source: 'trial',
		strategy: '',
		taskId: 12,
		trial: '5'
	});
	for (const id of ['', '0', '1.2', '-5', '1e2', '9007199254740992']) {
		assert.equal(preset('source=backtest&task_id=' + id).taskId, undefined);
	}
});

test('preview sends only the fields applicable to the selected source', () => {
	const selection = { strategy: 'trend', revision: 'abc', taskId: 51, trial: 'group/1' };
	assert.deepEqual(previewRequest('strategy', selection, 'paper', 1024), {
		source: 'strategy',
		strategy: 'trend',
		revision: 'abc',
		account: 'paper',
		port: 1024
	});
	assert.deepEqual(previewRequest('backtest', selection, 'paper', 8080), {
		source: 'backtest',
		task_id: 51,
		account: 'paper',
		port: 8080
	});
	assert.deepEqual(previewRequest('trial', selection, 'paper', 8080), {
		source: 'trial',
		task_id: 51,
		trial: 'group/1',
		account: 'paper',
		port: 8080
	});
	assert.equal(previewRequest('trial', { ...selection, trial: '' }, 'paper', 8080), undefined);
	assert.equal(previewRequest('backtest', { ...selection, taskId: 0 }, 'paper', 8080), undefined);
	assert.equal(
		previewRequest('strategy', { ...selection, strategy: '' }, 'paper', 8080),
		undefined
	);
	assert.equal(previewRequest('strategy', selection, '', 8080), undefined);
	for (const port of [undefined, 0, 1023, 65536, 1024.5, NaN]) {
		assert.equal(previewRequest('strategy', selection, 'paper', port), undefined);
	}
});

test('run controls distinguish active, stopping and terminal states', () => {
	for (const status of ['starting', 'running']) {
		assert.equal(canStop(status), true);
		assert.equal(isActive(status), true);
	}
	assert.equal(canStop('stopping'), false);
	assert.equal(isActive('stopping'), true);
	for (const status of ['stopped', 'exited', 'failed']) {
		assert.equal(canStop(status), false);
		assert.equal(isActive(status), false);
	}
});

test('dashboard link uses the server URL and permits HTTP(S) or a local path', () => {
	for (const url of ['/dash', 'http://127.0.0.1:8080/dash', 'https://example.com/dash']) {
		assert.equal(dashboardHref(url), url);
	}
	for (const url of [
		undefined,
		'//example.com',
		'/\\example.com',
		'/\n/example.com',
		'javascript:alert(1)'
	]) {
		assert.equal(dashboardHref(url), undefined);
	}
});

test('a multi-market deployment names one account per market and is ready only when every market is', () => {
	const markets = [
		{ label: 'crypto', venue: 'binance', type: 'linear' },
		{ label: 'us_stock', venue: 'alpaca', type: 'spot' }
	];
	assert.equal(marketAccounts(markets, { crypto: 'p1' }), undefined);
	assert.deepEqual(marketAccounts(markets, { crypto: 'p1', us_stock: 'p2' }), {
		account: 'p1',
		accounts: { us_stock: 'p2' }
	});
	assert.deepEqual(marketAccounts(markets.slice(0, 1), { crypto: 'p1' }), {
		account: 'p1',
		accounts: undefined
	});
	const selection = { strategy: 'trend', revision: 'abc', trial: '' };
	assert.deepEqual(previewRequest('strategy', selection, 'p1', 2000, { us_stock: 'p2' }), {
		source: 'strategy',
		strategy: 'trend',
		revision: 'abc',
		account: 'p1',
		port: 2000,
		accounts: { us_stock: 'p2' }
	});
	assert.equal('accounts' in previewRequest('strategy', selection, 'p1', 2000), false);
	assert.equal(marketsReady([{ ready: true }, { ready: false }]), false);
	assert.equal(marketsReady([{ ready: true }, { ready: true }]), true);
});
