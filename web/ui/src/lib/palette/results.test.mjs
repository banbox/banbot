import assert from 'node:assert/strict';
import test from 'node:test';
import {
	hitDestination,
	isPaletteShortcut,
	matchesPaletteItem,
	safeStrategyPath
} from './results.ts';

test('links preserve task IDs and round-trip strategy, market and job parameters', () => {
	const url = (hit, live) =>
		new URL(hitDestination({ label: 'record', ...hit }, live), 'http://localhost');
	const id = '9223372036854775807';
	for (const [kind, path] of [
		['backtest', '/backtest/item'],
		['download', '/data/download'],
		['optimize', '/optimize']
	]) {
		const link = url({ kind, id }, false);
		assert.equal(link.pathname, path);
		assert.equal(link.searchParams.get('id'), id);
	}
	const path = 'trend/均线 + v2.go';
	assert.equal(url({ kind: 'strategy', path }, false).searchParams.get('path'), path);
	assert.equal(
		url({ kind: 'symbol', id: '2', market: 'crypto', venue: 'binance' }, false).pathname,
		'/data/item'
	);
	const pair = 'BTC/USDT:USDT';
	assert.equal(url({ kind: 'symbol', pair }, true).searchParams.get('pair'), pair);
	const job = url({ kind: 'job', strategy: 'Trend&pair=other', pair, timeframe: '5m' }, true);
	assert.equal(job.pathname, '/dash/strat_job');
	assert.deepEqual(Object.fromEntries(job.searchParams), {
		strategy: 'Trend&pair=other',
		pair,
		tf: '5m'
	});
	assert.equal(url({ kind: 'account' }, true).pathname, '/dash/board');
});

test('routes reject path escapes, opaque URLs, invalid IDs and cross-surface kinds', () => {
	for (const path of [
		'../x.go',
		'folder/../x.go',
		'/tmp/x.go',
		'C:\\x.go',
		'https://example.test/x.go',
		'./x.go',
		'folder/x.yml'
	]) {
		assert.equal(safeStrategyPath(path), false, path);
		assert.equal(hitDestination({ kind: 'strategy', label: path, path }, false), undefined);
	}
	for (const id of ['0', '-1', '1&path=../x', '1e3', 'javascript:alert(1)']) {
		assert.equal(hitDestination({ kind: 'backtest', label: id, id }, false), undefined);
	}
	assert.equal(hitDestination({ kind: 'backtest', label: '1', id: '1' }, true), undefined);
	assert.equal(hitDestination({ kind: 'account', label: 'paper' }, false), undefined);
});

test('local results match bilingual labels and treat metacharacters literally', () => {
	const item = { label: '新建回测', category: '命令', aliases: ['New backtest', 'Command'] };
	for (const query of ['', '回测', 'NEW  Backtest', '命令 Backtest'])
		assert.equal(matchesPaletteItem(item, query), true);
	for (const query of ['.*', '删除', 'new order'])
		assert.equal(matchesPaletteItem(item, query), false);
});

test('the shortcut supports Command and Control without consuming composition or repeats', () => {
	const key = {
		key: 'k',
		metaKey: false,
		ctrlKey: false,
		altKey: false,
		shiftKey: false,
		isComposing: false,
		repeat: false
	};
	assert.equal(isPaletteShortcut({ ...key, metaKey: true }), true);
	assert.equal(isPaletteShortcut({ ...key, ctrlKey: true, key: 'K' }), true);
	assert.equal(isPaletteShortcut(key), false);
	for (const modifier of ['altKey', 'shiftKey', 'isComposing', 'repeat']) {
		assert.equal(isPaletteShortcut({ ...key, ctrlKey: true, [modifier]: true }), false);
	}
});
