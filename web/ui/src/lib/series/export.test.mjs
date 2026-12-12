import assert from 'node:assert/strict';
import test from 'node:test';
import Papa from 'papaparse';
import { seriesCSV } from './export.ts';

test('preserves the projection, exact integers, missing, null, and typed JSON cells', () => {
	const fields = ['end_ms', 'missing', 'null', 'empty', 'array', 'amount', 'flag', 'note,\n"'];
	const csv = seriesCSV(
		[
			{
				time_ms: 1700000000000,
				end_ms: 1700000060000,
				closed: false,
				values: {
					end_ms: 9007199254740993n,
					null: null,
					empty: '',
					array: [1n, null, false],
					amount: -1.5,
					flag: true,
					'note,\n"': '=1+1\n../../secrets, "quoted"'
				}
			}
		],
		fields
	);
	const parsed = Papa.parse(csv, { skipEmptyLines: true });
	assert.deepEqual(parsed.errors, []);
	assert.deepEqual(parsed.data, [
		['time_ms', 'end_ms', 'closed', ...fields.map((field) => `values.${field}`)],
		[
			'1700000000000',
			'1700000060000',
			'false',
			'9007199254740993',
			'',
			'null',
			'""',
			'[1,null,false]',
			'-1.5',
			'true',
			JSON.stringify('=1+1\n../../secrets, "quoted"')
		]
	]);
});
