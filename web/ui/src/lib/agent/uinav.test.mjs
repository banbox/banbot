import assert from 'node:assert/strict';
import test from 'node:test';
import { resolveUIRoute } from './uiroutes.ts';
import { pageSelection, pageDraft, MAX_DRAFT_SUMMARY } from './context.ts';
import {
	registerUIHandler,
	registerFormPrefill,
	registerFocusTarget,
	runUICmd,
	uiCaps,
	UI_OPS,
	LIVE_READONLY_OPS
} from './uibus.ts';

test('research routes accept only known names and numeric backtest IDs', () => {
	assert.equal(resolveUIRoute('backtest_item', '42', false), '/backtest/item?id=42');
	assert.equal(resolveUIRoute('backtest_item', undefined, false), undefined);
	assert.equal(resolveUIRoute('backtest_item', '4x', false), undefined);
	assert.equal(resolveUIRoute('backtest_item', '0', false), undefined);
	assert.equal(resolveUIRoute('optimize', undefined, false), '/optimize');
	assert.equal(resolveUIRoute('deploy', '', false), '/trade');
	assert.equal(resolveUIRoute('strategy', '1', false), undefined);
	for (const bad of [
		'https://evil.example/',
		'//evil',
		'../x',
		'/backtest',
		'constructor',
		'__proto__',
		'toString',
		7,
		null
	]) {
		assert.equal(resolveUIRoute(bad, undefined, false), undefined, String(bad));
	}
});

test('live routes are separate from research routes and ids stay in the query', () => {
	assert.equal(resolveUIRoute('order', '7', true), '/dash/order?id=7');
	assert.equal(resolveUIRoute('order', undefined, true), '/dash/order');
	assert.equal(resolveUIRoute('order', 'abc', true), undefined);
	assert.equal(resolveUIRoute('approvals', 'abcDEF_1', true), '/dash/approvals?id=abcDEF_1');
	assert.equal(resolveUIRoute('approvals', 'a/b', true), undefined);
	assert.equal(resolveUIRoute('approvals', 'a&x=1', true), undefined);
	assert.equal(resolveUIRoute('script', 'x', true), undefined);
	assert.equal(resolveUIRoute('backtest_new', undefined, true), undefined);
	assert.equal(resolveUIRoute('approvals', undefined, false), undefined);
});

test('selection and draft reports respect the backend limits', () => {
	assert.deepEqual(pageSelection('opt_trial', 'abc123def456'), {
		kind: 'opt_trial',
		id: 'abc123def456'
	});
	assert.deepEqual(pageSelection('order', 42), { kind: 'order', id: '42' });
	assert.deepEqual(pageSelection('compare_batch', '12,15,19'), {
		kind: 'compare_batch',
		id: '12,15,19'
	});
	assert.equal(pageSelection('order', ''), undefined);
	assert.equal(pageSelection('order', 'a b'), undefined);
	assert.equal(pageSelection('order', 'x'.repeat(129)), undefined);
	assert.equal(pageSelection('password', '1'), undefined);
	assert.equal(pageSelection('order', 1.5), undefined);
	assert.equal(pageDraft('deploy', '   '), undefined);
	assert.equal(pageDraft('secrets', 'x'), undefined);
	const yaml = pageDraft('backtest_yaml', 'k: v\n'.repeat(1000));
	assert.ok(new TextEncoder().encode(yaml.summary).length <= MAX_DRAFT_SUMMARY);
	const wide = pageDraft('factor', '数据'.repeat(2000));
	assert.ok(new TextEncoder().encode(wide.summary).length <= MAX_DRAFT_SUMMARY);
	assert.equal(pageDraft('factor', '😀'.repeat(1500)).summary.includes('�'), false);
});

test('capabilities include the navigation ops and live read-only covers form and panel ops', () => {
	for (const op of ['openPage', 'focusItem', 'prefillForm', 'openTaskPanel'])
		assert.ok(uiCaps().ops.includes(op) && UI_OPS.includes(op));
	assert.deepEqual([...LIVE_READONLY_OPS].sort(), ['openTaskPanel', 'prefillForm', 'setWatchlist']);
});

test('prefillForm fills a registered form, never one that is not open, and never on live pages', async () => {
	const missing = await runUICmd(
		{ id: 'a', op: 'prefillForm', args: { form: 'optimize', fields: { trials: 5 } } },
		{ live: false }
	);
	assert.deepEqual(missing, { applied: false, reason: 'form_not_open' });
	const seen = [];
	const off = registerFormPrefill(
		'optimize',
		(fields) => (seen.push(fields), { applied: true, detail: 'filled' })
	);
	const ok = await runUICmd(
		{ id: 'b', op: 'prefillForm', args: { form: 'optimize', fields: { trials: 5 } } },
		{ live: false }
	);
	assert.deepEqual(ok, { applied: true, detail: 'filled' });
	assert.deepEqual(seen, [{ trials: 5 }]);
	assert.equal(
		(
			await runUICmd(
				{ id: 'c', op: 'prefillForm', args: { form: 'optimize', fields: { trials: 6 } } },
				{ live: true }
			)
		).reason,
		'readonly_live'
	);
	assert.equal(seen.length, 1);
	assert.equal(
		(
			await runUICmd(
				{ id: 'd', op: 'prefillForm', args: { form: 'optimize', fields: [] } },
				{ live: false }
			)
		).reason,
		'form_not_open'
	);
	assert.equal(
		(await runUICmd({ id: 'e', op: 'prefillForm', args: { fields: {} } }, { live: false })).reason,
		'form_not_open'
	);
	off();
	assert.equal(
		(
			await runUICmd(
				{ id: 'f', op: 'prefillForm', args: { form: 'optimize', fields: { a: 1 } } },
				{ live: false }
			)
		).reason,
		'form_not_open'
	);
});

test('focusItem highlights a registered row and reports a missing one', async () => {
	assert.equal(
		(await runUICmd({ id: 'a', op: 'focusItem', args: { kind: 'order', id: '9' } }, { live: true }))
			.reason,
		'no_target'
	);
	const off = registerFocusTarget('order', (id) => id === '9');
	assert.equal(
		(await runUICmd({ id: 'b', op: 'focusItem', args: { kind: 'order', id: '9' } }, { live: true }))
			.applied,
		true
	);
	assert.deepEqual(
		await runUICmd({ id: 'c', op: 'focusItem', args: { kind: 'order', id: '10' } }, { live: true }),
		{ applied: false, reason: 'not_found' }
	);
	assert.equal(
		(await runUICmd({ id: 'd', op: 'focusItem', args: { kind: 'order', id: 9 } }, { live: true }))
			.reason,
		'no_target'
	);
	off();
});

test('openPage and openTaskPanel degrade without a page handler and stay off live for the panel', async () => {
	assert.equal(
		(await runUICmd({ id: 'a', op: 'openPage', args: { route: 'optimize' } }, { live: false }))
			.reason,
		'ui_op_unsupported'
	);
	assert.equal(
		(await runUICmd({ id: 'b', op: 'openTaskPanel' }, { live: true })).reason,
		'readonly_live'
	);
	const opened = [];
	const off = registerUIHandler({
		ops: ['openPage', 'openTaskPanel'],
		run: (op, args) => (opened.push([op, args]), { applied: true })
	});
	assert.equal(
		(await runUICmd({ id: 'c', op: 'openPage', args: { route: 'order', id: '3' } }, { live: true }))
			.applied,
		true
	);
	assert.equal((await runUICmd({ id: 'd', op: 'openTaskPanel' }, { live: false })).applied, true);
	assert.equal((await runUICmd({ id: 'e', op: 'openTaskPanel' }, { live: true })).applied, false);
	assert.deepEqual(
		opened.map(([op]) => op),
		['openPage', 'openTaskPanel']
	);
	off();
});
