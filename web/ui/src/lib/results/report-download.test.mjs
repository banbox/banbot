import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
	fillSummaryRows,
	metricExportRows,
	orderExportRows,
	recordedFillRows,
	serializeReport
} from './report-download.ts';

test('CSV escapes delimiters, newlines and formulas while JSON preserves values and nulls', () => {
	const rows = [
		{ label: '  =cmd("x,y")\n', amount: -4, pending: null },
		{ label: 'ETH', amount: 0, pending: false }
	];
	assert.equal(
		serializeReport(rows, 'csv'),
		'"label","amount","pending"\r\n"\'  =cmd(""x,y"")\n",-4,\r\n"ETH",0,false\r\n'
	);
	assert.deepEqual(JSON.parse(serializeReport(rows, 'json')), rows);
	assert.equal(serializeReport([{ tag: '＝1' }], 'csv'), '"tag"\r\n"\'＝1"\r\n');
});

test('order export uses an allowlist, including zero values and the report index', () => {
	const order = {
		id: 7,
		resultIndex: 0,
		symbol: 'BTC',
		enter: { filled: 0, fee: 0 },
		info: { private: 1 }
	};
	const [row] = orderExportRows([order]);
	assert.equal(row.order_id, 7);
	assert.equal(row.result_index, 0);
	assert.equal(row.entry_filled, 0);
	assert.equal(row.exit_filled, null);
	assert.ok(!('info' in row));
});

test('fill summaries include actual positive quantities and identify the cumulative leg', () => {
	const order = {
		id: 7,
		resultIndex: 1,
		symbol: 'BTC',
		enter: { filled: 0 },
		exit: {
			amount: 5,
			filled: 2,
			average: 44.5,
			update_at: 10,
			fee: 0,
			fee_type: 'USD',
			side: 'sell'
		}
	};
	const [row] = fillSummaryRows([order]);
	assert.equal(fillSummaryRows([order]).length, 1);
	assert.equal(row.action, 'exit');
	assert.equal(row.quantity, 2);
	assert.equal(row.average_price, 44.5);
	assert.equal(row.last_update_ms, 10);
	assert.equal(row.fee, 0);
});

test('recorded fill projection ignores signal events and preserves exact order ID strings', () => {
	const order_ids = ['9007199254740993'];
	const rows = recordedFillRows([{ kind: 'signal' }, { kind: 'fill', order_ids, time_ms: 7 }]);
	assert.equal(rows.length, 1);
	assert.deepEqual(rows[0].order_ids, order_ids);
	assert.equal(rows[0].price, null);
});

test('missing and zero metrics are distinct in export', () => {
	assert.deepEqual(metricExportRows({ sharpe: 0, ulcerIndex: undefined }), [
		{ metric: 'sharpe', value: 0 },
		{ metric: 'ulcerIndex', value: null }
	]);
});
