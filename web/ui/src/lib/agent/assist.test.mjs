import assert from 'node:assert/strict';
import test from 'node:test';
import { suggestionKeys, pageKind, cleanPath } from './suggest.ts';
import { describeTool, toolGroup, isKillSwitchResult } from './humanize.ts';
import { askAssistant, cleanQuestion, agentAsk } from './ask.ts';
import {
	mapOptimizePrefill,
	mapDeployPrefill,
	mapDownloadPrefill,
	optimizeSummary,
	deploySummary
} from './prefill.ts';
import { get } from 'svelte/store';

test('locale prefixes, queries and slashes do not hide the page', () => {
	assert.equal(cleanPath('/en-US/backtest/item?id=3'), '/backtest/item');
	assert.equal(cleanPath('/zh-CN'), '/');
	assert.equal(cleanPath('/optimize/'), '/optimize');
	assert.equal(pageKind('/en-US/backtest/new', false), 'backtest_new');
	assert.equal(pageKind('/backtest/item', false), 'backtest_item');
	assert.equal(pageKind('/backtest', false), 'backtest');
	assert.equal(pageKind('/data/download', false), 'data');
	assert.equal(pageKind('/dash/order', true), 'live_order');
	assert.equal(pageKind('/dash/board', true), 'live');
	assert.equal(pageKind('/dash/order', false), 'research');
});

test('every page offers three or four distinct suggestions and live differs from research', () => {
	const pages = [
		'/',
		'/backtest',
		'/backtest/new',
		'/backtest/item',
		'/data',
		'/optimize',
		'/trade',
		'/script',
		'/tasks',
		'/kline',
		'/strategy'
	];
	for (const page of pages) {
		const keys = suggestionKeys(page, false);
		assert.ok(keys.length >= 3 && keys.length <= 4, page);
		assert.equal(new Set(keys).size, keys.length, page);
	}
	for (const page of [
		'/dash/board',
		'/dash/order',
		'/dash/approvals',
		'/dash/script',
		'/dash/kline',
		'/dash/risk'
	]) {
		const keys = suggestionKeys(page, true);
		assert.ok(keys.length >= 3 && keys.length <= 4, page);
		assert.ok(
			keys.every((k) => !k.startsWith('bt_') && !k.startsWith('opt_')),
			page
		);
	}
	assert.ok(suggestionKeys('/dash/board', true).includes('live_pause'));
	assert.ok(suggestionKeys('/backtest', false).includes('bt_compare'));
	const copy = suggestionKeys('/', false);
	copy.push('x');
	assert.equal(suggestionKeys('/', false).length, 4);
});

test('tool names become plain-language groups and writes are marked', () => {
	assert.equal(describeTool('get_backtest_summary').group, 'backtest_read');
	assert.equal(describeTool('get_backtest_summary').write, false);
	assert.equal(describeTool('submit_backtest').write, true);
	assert.equal(describeTool('close_order').write, true);
	assert.equal(describeTool('close_order').trading, true);
	assert.equal(describeTool('activate_script').group, 'script_write');
	assert.equal(describeTool('script_run').write, false);
	assert.equal(describeTool('script_run').group, 'script_try');
	assert.equal(describeTool('get_kline').group, 'data_read');
	assert.equal(describeTool('list_orders').group, 'live_read');
	assert.equal(describeTool('get_kill_switch').write, false);
	assert.equal(describeTool('trip_kill_switch').write, true);
	assert.equal(describeTool('totally_new_thing').write, true);
	assert.equal(describeTool('get_something_new').write, false);
	assert.equal(toolGroup(undefined), 'generic_read');
	assert.equal(isKillSwitchResult({ error: { reason: 'kill_switch' } }), true);
	assert.equal(isKillSwitchResult({ error: { reason: 'other' } }), false);
	assert.equal(isKillSwitchResult(undefined), false);
});

test('questions from the palette are normalized and delivered once per ask', () => {
	assert.equal(cleanQuestion('  hello \n world  '), 'hello world');
	assert.equal(cleanQuestion('   '), undefined);
	assert.equal(cleanQuestion('x'.repeat(5000)).length, 4000);
	assert.equal(askAssistant('  '), false);
	assert.equal(askAssistant('RSI?'), true);
	const first = get(agentAsk);
	assert.equal(first.text, 'RSI?');
	askAssistant('RSI?');
	assert.notEqual(get(agentAsk).seq, first.seq);
});

const optOptions = {
	strategies: ['trend', 'grid'],
	samplers: ['bayes', 'grid'],
	pickers: ['good3']
};

test('optimize prefill maps known fields and rejects anything else whole', () => {
	const ok = mapOptimizePrefill(
		{
			strategy: 'trend',
			sampler: 'bayes',
			rounds: 40,
			review_period: '3y',
			run_period: '6M',
			parameters: { fast: { min: 5, max: 20 }, slow: { values: [30, 60] } }
		},
		optOptions
	);
	assert.equal(ok.ok, true);
	assert.deepEqual(ok.values.parameters, [
		{ name: 'fast', min: '5', max: '20', values: '' },
		{ name: 'slow', min: '', max: '', values: '30,60' }
	]);
	assert.equal(ok.values.rolling, true);
	assert.equal(ok.values.review, '3y');
	const list = mapOptimizePrefill({ parameters: [{ name: 'a', min: 1, max: 2 }] }, optOptions);
	assert.equal(list.ok, true);
	for (const bad of [
		{ strategy: 'nope' },
		{ sampler: 'x' },
		{ rounds: 0 },
		{ rounds: 501 },
		{ rounds: 1.5 },
		{ concurrency: 9 },
		{ rolling: 'yes' },
		{ review_period: 'forever' },
		{ parameters: {} },
		{ parameters: { a: { min: 5, max: 1 } } },
		{ parameters: { a: { values: [] } } },
		{
			parameters: [
				{ name: 'a', min: 1, max: 2 },
				{ name: 'a', min: 1, max: 2 }
			]
		},
		{ submit: true },
		{ rounds: 10, extra: 1 },
		{}
	])
		assert.equal(mapOptimizePrefill(bad, optOptions).ok, false, JSON.stringify(bad));
	assert.equal(mapOptimizePrefill({ strategy: '' }, optOptions).ok, true);
	const summary = optimizeSummary({
		strategy: '',
		sampler: 'bayes',
		picker: 'good3',
		rounds: 30,
		concurrency: 1,
		rolling: false,
		review: '3y',
		run: '6M',
		parameters: [{ name: 'fast', min: '5', max: '20', values: '' }],
		config: 'abc'
	});
	assert.match(summary, /strategy=all/);
	assert.match(summary, /fast=5\.\.20/);
	assert.match(summary, /config=3 chars/);
	assert.doesNotMatch(summary, /abc/);
});

test('deploy prefill only accepts paper accounts and sane ports', () => {
	const options = { strategies: ['trend'], paperAccounts: ['paper1'] };
	const ok = mapDeployPrefill({ strategy: 'trend', account: 'paper1', port: 18081 }, options);
	assert.equal(ok.ok, true);
	assert.equal(ok.values.source, 'strategy');
	assert.equal(mapDeployPrefill({ source: 'backtest', task_id: 12 }, options).values.taskId, 12);
	for (const bad of [
		{ account: 'live_main' },
		{ account: 'paper1', env: 'prod' },
		{ live_account: 'x' },
		{ port: 80 },
		{ port: 70000 },
		{ strategy: 'nope' },
		{ source: 'file' },
		{ task_id: 0 },
		{ trial: 'a b' },
		{}
	])
		assert.equal(mapDeployPrefill(bad, options).ok, false, JSON.stringify(bad));
	const text = deploySummary({
		source: 'strategy',
		strategy: 'trend',
		trial: '',
		hasAccount: true
	});
	assert.equal(text, 'source=strategy; strategy=trend; account=chosen');
});

test('download prefill validates market, symbols, periods and wall times', () => {
	const options = { markets: ['crypto', 'perp'], periods: ['1m', '1h', '1d'] };
	const ok = mapDownloadPrefill(
		{
			market: 'crypto',
			symbols: ['BTC/USDT', 'BTC/USDT', 'ETH/USDT'],
			periods: ['1d', '1h'],
			start_time: '2025-01-01',
			end_time: '2025-06-01 08:00'
		},
		options
	);
	assert.equal(ok.ok, true);
	assert.deepEqual(ok.values.symbols, ['BTC/USDT', 'ETH/USDT']);
	assert.deepEqual(ok.values.periods, ['1h', '1d']);
	for (const bad of [
		{ exchange: 'binance' },
		{ market: 'swap' },
		{ symbols: 'BTC' },
		{ symbols: ['a b'] },
		{ periods: ['3s'] },
		{ periods: [] },
		{ start_time: 'yesterday' },
		{ start_time: 1700000000000 },
		{ run: true },
		{}
	])
		assert.equal(mapDownloadPrefill(bad, options).ok, false, JSON.stringify(bad));
	assert.equal(mapDownloadPrefill({ market: '' }, options).ok, true);
});

test('an applied command keeps its undo in the browser only', async () => {
	const { registerUIHandler, runUICmd } = await import('./uibus.ts');
	let undone = 0;
	const off = registerUIHandler({
		ops: ['openPage'],
		run: () => ({
			applied: true,
			undo: () => {
				undone++;
			}
		})
	});
	const out = await runUICmd({ id: 'a', op: 'openPage', args: {} }, { live: false });
	assert.equal(out.applied, true);
	assert.equal(typeof out.undo, 'function');
	await out.undo();
	assert.equal(undone, 1);
	off();
	const off2 = registerUIHandler({
		ops: ['openPage'],
		run: () => ({ applied: false, reason: 'x', undo: () => {} })
	});
	assert.equal(
		(await runUICmd({ id: 'b', op: 'openPage', args: {} }, { live: false })).undo,
		undefined
	);
	off2();
});
