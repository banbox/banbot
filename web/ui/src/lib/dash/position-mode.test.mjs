import assert from 'node:assert/strict';
import test from 'node:test';
import { positionModeState, switchTarget } from './position-mode.ts';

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
