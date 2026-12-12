import assert from 'node:assert/strict';
import test from 'node:test';
import { registerUIHandler, runUICmd, uiCaps, hasUIHandler, UI_OPS } from './uibus.ts';
import { parseResultView, hasChartContent } from './result.ts';
import {
	buildMarkers,
	buildOverlays,
	buildSeries,
	buildHighlight,
	barIndex,
	clampRange,
	findSymbol,
	safeColor
} from '../kline/agentui.ts';
import { diffLines, changedLines } from '../script/diff.ts';

const bars = [0, 1, 2, 3, 4].map((i) => ({ timestamp: 1000 + i * 60, high: 10 + i, low: 5 + i }));
const colors = { long: '#0a0', short: '#a00' };

test('capabilities announce protocol v1 and every op', () => {
	assert.deepEqual(uiCaps(), { v: 1, ops: [...UI_OPS] });
});

test('bus: no chart, handler routing, live read-only, errors', async () => {
	assert.equal(hasUIHandler(), false);
	assert.deepEqual(await runUICmd({ id: 'a', op: 'clear' }, { live: false }), {
		applied: false,
		reason: 'no_chart'
	});
	assert.equal(
		(await runUICmd({ id: 'a', op: 'trade' }, { live: false })).reason,
		'ui_op_unsupported'
	);
	const calls = [];
	const off = registerUIHandler({
		ops: ['clear', 'setWatchlist'],
		run: (op, args) => (calls.push([op, args]), { applied: true, detail: 'x'.repeat(500) })
	});
	const out = await runUICmd({ id: 'a', op: 'clear', args: { k: 1 } }, { live: true });
	assert.equal(out.applied, true);
	assert.equal(out.detail.length, 200);
	assert.deepEqual(calls, [['clear', { k: 1 }]]);
	// live pages never change watchlist state, even if a handler exists
	assert.deepEqual(
		await runUICmd({ id: 'b', op: 'setWatchlist', args: { symbols: ['A'] } }, { live: true }),
		{ applied: false, reason: 'readonly_live' }
	);
	assert.equal((await runUICmd({ id: 'b', op: 'setWatchlist' }, { live: false })).applied, true);
	const off2 = registerUIHandler({
		ops: ['clear'],
		run: () => {
			throw new Error('boom');
		}
	});
	assert.deepEqual(await runUICmd({ id: 'c', op: 'clear' }, { live: false }), {
		applied: false,
		reason: 'ui_error',
		detail: 'boom'
	});
	off2();
	assert.equal((await runUICmd({ id: 'c', op: 'clear' }, { live: false })).applied, true);
	off();
	assert.equal(hasUIHandler(), false);
});

test('markers map to barSignal with the established postion spelling', () => {
	const { items, skipped } = buildMarkers(
		[
			{ time_ms: 1065, side: 'long', text: 'buy' },
			{ time_ms: 1180, position: 'top', text: 'sell', color: '#123456' },
			{ time_ms: 5, text: 'before data' },
			{ time_ms: 999999, text: 'after data' },
			{ text: 'no time' }
		],
		bars,
		colors
	);
	assert.equal(skipped, 3);
	assert.equal(items.length, 2);
	assert.deepEqual(items[0], {
		name: 'barSignal',
		points: [{ timestamp: 1060, value: 6 }],
		extendData: { postion: 'bottom', text: 'buy', bgColor: '#0a0' },
		groupId: 'agent_ui',
		lock: true,
		visible: true
	});
	assert.equal(items[1].extendData.postion, 'top');
	assert.equal(items[1].points[0].value, 13);
	assert.equal(items[1].extendData.bgColor, '#123456');
	assert.ok(!('position' in items[0].extendData));
});

test('colors are validated and overlays only use the allow list', () => {
	assert.equal(safeColor('url(javascript:1)', 'x'), 'x');
	assert.equal(safeColor('rgba(1,2,3,0.5)', 'x'), 'rgba(1,2,3,0.5)');
	const { items, skipped } = buildOverlays(
		[
			{
				name: 'segment',
				points: [
					{ time_ms: 1000, price: 5 },
					{ time_ms: 1120, price: 9 }
				]
			},
			{ name: 'trade', points: [{ time_ms: 1000, price: 5 }] },
			{
				name: 'segment',
				points: [
					{ time_ms: 1000, price: 5 },
					{ time_ms: 7, price: 9 }
				]
			},
			{ name: 'note', text: 'hi', points: [{ time_ms: 1060, price: 7 }] }
		],
		bars
	);
	assert.deepEqual(
		items.map((o) => o.name),
		['segment', 'note']
	);
	assert.equal(skipped, 2);
	assert.equal(items[1].extendData.in_text, 'hi');
});

test('series align to bars and highlight builds a rectangle or line', () => {
	const { items } = buildSeries(
		[
			{
				name: 'ma',
				pane: 'main',
				points: [
					{ time_ms: 1000, value: 7 },
					{ time_ms: 1061, value: '8' },
					{ time_ms: 0, value: 1 },
					{ time_ms: 1120, value: NaN }
				]
			}
		],
		bars
	);
	assert.deepEqual(items, [{ name: 'ma', pane: 'main', values: { 1000: 7, 1060: 8 } }]);
	const range = buildHighlight({ start_ms: 1060, end_ms: 1180 }, bars);
	assert.equal(range.name, 'rect');
	assert.deepEqual(range.points, [
		{ timestamp: 1060, value: 13 },
		{ timestamp: 1180, value: 6 }
	]);
	assert.equal(buildHighlight({ time_ms: 1 }, bars), undefined);
	assert.equal(buildHighlight({ time_ms: 1120 }, bars).name, 'verticalStraightLine');
	assert.equal(barIndex(bars, 1239), 3);
	assert.equal(barIndex(bars, 1300), -1);
});

test('range clamp keeps the newest bars and symbols resolve loosely', () => {
	assert.deepEqual(clampRange(0, 1000 * 60 * 100, 60, 10), [1000 * 60 * 90, 1000 * 60 * 100]);
	assert.deepEqual(clampRange(5, 10, 60, 10), [5, 10]);
	const all = [
		{ ticker: 'BTC/USDT:USDT', exchange: 'binance', market: 'linear' },
		{ ticker: 'BTC/USDT', exchange: 'binance', market: 'spot' },
		{ ticker: 'ETH/USDT:USDT', exchange: 'binance', market: 'linear' }
	];
	assert.equal(findSymbol(all, 'btcusdt', all[1]).market, 'spot');
	assert.equal(findSymbol(all, 'BTC/USDT:USDT', all[1]).market, 'linear');
	assert.equal(findSymbol(all, 'eth', all[0]).ticker, 'ETH/USDT:USDT');
	assert.equal(findSymbol(all, 'doge', all[0]), undefined);
});

test('result protocol: keyed, kind entries, nested output, tables and symbols', () => {
	assert.equal(parseResultView({ rows: 1 }), undefined);
	const keyed = parseResultView({
		output: {
			markers: [{ time_ms: 1 }],
			symbols: ['A', { symbol: 'B', score: '2' }, 7],
			table: { columns: ['a', 'b'], rows: [[1, 2], { a: 3 }] }
		}
	});
	assert.equal(keyed.markers.length, 1);
	assert.deepEqual(
		keyed.symbols.map((s) => s.ticker),
		['A', 'B']
	);
	assert.equal(keyed.symbols[1].score, 2);
	assert.deepEqual(keyed.tables[0].rows, [
		['1', '2'],
		['3', '']
	]);
	const kinds = parseResultView([
		{ kind: 'overlay', items: [{ name: 'rect' }] },
		{ kind: 'series', items: [{ name: 's' }] },
		{ kind: 'table', columns: ['x'], rows: Array.from({ length: 80 }, (_, i) => [i]) }
	]);
	assert.equal(kinds.overlays.length, 1);
	assert.ok(hasChartContent(kinds));
	assert.equal(kinds.tables[0].rows.length, 50);
	assert.equal(kinds.tables[0].more, 30);
});

test('line diff', () => {
	const rows = diffLines('a\nb\nc', 'a\nB\nc\nd');
	assert.deepEqual(
		rows.map((r) => r.kind + r.text),
		['samea', 'delb', 'addB', 'samec', 'addd']
	);
	assert.equal(changedLines(rows), 3);
	assert.equal(changedLines(diffLines('x', 'x')), 0);
});

test('script output reads columns and rows at the top level, tool results do not', async () => {
	const { parseScriptOutput, parseResultView, scriptNotes } = await import('./result.ts');
	const out = { columns: ['symbol', 'rsi'], rows: [['BTC/USDT', 28.4]], notes: ['done', ''] };
	const view = parseScriptOutput(out);
	assert.equal(view.tables.length, 1);
	assert.deepEqual(view.tables[0].columns, ['symbol', 'rsi']);
	assert.equal(parseResultView(out), undefined);
	assert.deepEqual(scriptNotes(out), ['done']);
	assert.deepEqual(scriptNotes({ notes: 'one' }), ['one']);
	assert.equal(parseScriptOutput({ rsi: 3 }), undefined);
	assert.equal(parseScriptOutput(null), undefined);
	const mixed = parseScriptOutput({ rows: [{ a: 1 }], markers: [{ ts: 1 }] });
	assert.equal(mixed.tables.length, 1);
	assert.equal(mixed.markers.length, 1);
});
