import assert from 'node:assert/strict';
import test from 'node:test';
import {
	positionModeReasons,
	positionModeState,
	refusalReason,
	switchTarget
} from './position-mode.ts';

test('a failed result has no position-mode state', () => {
	assert.equal(positionModeState({ code: 409, msg: 'busy' }), undefined);
	assert.equal(
		positionModeState({ code: 200, policy: 'oneway', reported: 'oneway', switchable: true })
			?.policy,
		'oneway'
	);
});

test('the switch target follows the issue, else the other mode, and is absent without a setter', () => {
	assert.equal(
		switchTarget({
			policy: 'oneway',
			reported: 'hedge',
			switchable: true,
			issue: { code: 'x', message: '', switch_to: 'oneway', switchable: true }
		}),
		'oneway'
	);
	assert.equal(switchTarget({ policy: 'auto', reported: 'oneway', switchable: true }), 'hedge');
	assert.equal(switchTarget({ policy: 'auto', reported: 'hedge', switchable: true }), 'oneway');
	assert.equal(switchTarget({ policy: 'oneway', reported: 'hedge', switchable: false }), undefined);
	assert.equal(switchTarget({ policy: 'oneway', reported: '', switchable: true }), undefined);
});

test('a typed refusal is recognised by its reason, an unknown one falls back to the message', () => {
	assert.equal(
		refusalReason({ code: 409, msg: 'x', reason: 'open_positions_or_orders' }),
		'open_positions_or_orders'
	);
	assert.equal(refusalReason({ code: 409, msg: 'x', reason: 'something_new' }), undefined);
	assert.equal(refusalReason({ code: 500, msg: 'x' }), undefined);
});

test('every typed reason has a message in both locales', async () => {
	const { readFileSync } = await import('node:fs');
	for (const locale of ['en-US', 'zh-CN']) {
		const messages = JSON.parse(
			readFileSync(new URL(`../../../messages/${locale}.json`, import.meta.url), 'utf8')
		);
		for (const reason of positionModeReasons)
			assert.ok(messages[`pm_reason_${reason}`], `${locale} pm_reason_${reason}`);
	}
});
