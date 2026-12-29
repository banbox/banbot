import assert from 'node:assert/strict';
import test from 'node:test';
import { resolveRange, settledDate } from './autoload.ts';

const day = 86_400_000;
const now = Date.UTC(2026, 5, 15, 10, 30);
const parse = (text) => {
	const m = /^(\d{4})(\d{2})(\d{2})$/.exec(text);
	return m ? Date.UTC(+m[1], +m[2] - 1, +m[3]) : NaN;
};
const range = (startText, endText, extra = {}) =>
	resolveRange({
		startText,
		endText,
		now,
		tfMs: day,
		maxBars: 100,
		parse,
		defaultStart: (end) => end - 10 * day,
		...extra
	});

test('empty inputs load the newest bars', () => {
	assert.deepEqual(range('', ''), {
		ok: true,
		start: now - 10 * day,
		end: now,
		cut: false,
		latest: true
	});
});

test("today's or a later end date runs up to now, an earlier one stays", () => {
	assert.equal(range('20260601', '20260615').end, now);
	assert.equal(range('20260601', '20270101').end, now);
	assert.equal(range('20260601', '20260610').end, Date.UTC(2026, 5, 10));
});

test('half-typed and reversed ranges are told apart', () => {
	assert.deepEqual(range('2026060', ''), { ok: false, error: 'invalid' });
	assert.deepEqual(range('20260601', '202606'), { ok: false, error: 'invalid' });
	assert.deepEqual(range('20260610', '20260601'), { ok: false, error: 'reversed' });
	assert.deepEqual(range('20260610', '20260610'), { ok: false, error: 'reversed' });
	assert.deepEqual(range('20260701', ''), { ok: false, error: 'reversed' });
});

test('a range longer than the bar limit keeps its start', () => {
	const got = range('20250101', '20260101');
	assert.equal(got.cut, true);
	assert.equal(got.end, got.start + 100 * day);
});

test('only complete dates act while typing', () => {
	for (const text of [
		'',
		'20260101',
		'2026-01-01',
		'2026/01/01',
		'2026-01-01 10:00',
		'202601011000'
	])
		assert.equal(settledDate(text), true, text);
	for (const text of ['2', '2026', '201201', '2026010', '2026-01', '2026-0101'])
		assert.equal(settledDate(text), false, text);
});
