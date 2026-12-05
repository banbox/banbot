import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseSeriesJSON, seriesCell } from '../series/values.ts';
import { alignOverlaySeries, readOverlaySeries } from './series-overlay.ts';

test('the last raw observation in each candle supplies a point or leaves a gap', () => {
	const rows = parseSeriesJSON(`[
		{"TimeMS":10,"Values":{"value":0}},
		{"TimeMS":20,"Values":{"value":3}},
		{"TimeMS":21,"Values":{"value":null}},
		{"TimeMS":30,"Values":{"value":"12"}},
		{"TimeMS":40,"Values":{"value":false}},
		{"TimeMS":50,"Values":{"value":{"integer":9007199254740993}}},
		{"TimeMS":60,"Values":{"value":9007199254740993}},
		{"TimeMS":75,"Values":{"value":7}},
		{"TimeMS":80,"Values":{}}
	]`);
	const bars = [10, 20, 30, 40, 50, 60, 80, 90, 90].map((timestamp) => ({ timestamp }));
	const { values, inspection } = alignOverlaySeries(bars, 10, rows, 'value');
	assert.deepEqual(
		[...values],
		[
			[10, 0],
			[60, Number(9007199254740993n)]
		]
	);
	assert.deepEqual(inspection, [...rows, { TimeMS: 90, Values: null }]);
	assert.deepEqual(
		inspection.map((row) => seriesCell(row.Values ?? {}, 'value')),
		[
			{ kind: 'number', text: '0' },
			{ kind: 'number', text: '3' },
			{ kind: 'null', text: 'NULL' },
			{ kind: 'string', text: '"12"' },
			{ kind: 'boolean', text: 'false' },
			{ kind: 'json', text: '{"integer":9007199254740993}' },
			{ kind: 'bigint', text: '9007199254740993' },
			{ kind: 'number', text: '7' },
			{ kind: 'missing', text: 'Missing' },
			{ kind: 'missing', text: 'Missing' }
		]
	);
});

test('the window reader pages in timestamp order and merges schema with raw keys', async () => {
	const starts = [];
	const result = await readOverlaySeries(
		async (start, limit) => {
			starts.push(start);
			return start === 1
				? {
						data: Array.from({ length: limit }, (_, i) => ({ TimeMS: i + 1, Values: { a: i } })),
						fields: [{ Name: 'schema_only' }]
					}
				: { data: [{ TimeMS: 1002, Values: { b: null } }], fields: null };
		},
		1,
		1003,
		() => true
	);
	assert.deepEqual(starts, [1, 1001]);
	assert.deepEqual(result.fields, ['schema_only', 'a', 'b']);
	assert.deepEqual(result.rows.at(-1), { TimeMS: 1002, Values: { b: null } });
});

test('the window reader drops stale results and rejects out-of-range or repeated rows', async () => {
	let active = true;
	assert.equal(
		await readOverlaySeries(
			async () => {
				active = false;
				return { data: null, fields: null };
			},
			1,
			3,
			() => active
		),
		undefined
	);
	for (const times of [[1, 1], [3]]) {
		const page = async () => ({
			data: times.map((TimeMS) => ({ TimeMS, Values: null })),
			fields: null
		});
		await assert.rejects(
			readOverlaySeries(page, 1, 3, () => true),
			/Invalid series timestamp/
		);
	}
});

test('the reader bounds dense source queries and withholds incomplete chart data', async () => {
	const result = await readOverlaySeries(
		async (start, limit) => ({
			data: Array.from({ length: limit }, (_, i) => ({ TimeMS: start + i, Values: { a: i } })),
			fields: [{ Name: 'a' }]
		}),
		1,
		100000,
		() => true
	);
	assert.deepEqual(result, { rows: [], fields: [], limited: true });
});
