import assert from 'node:assert/strict';
import test from 'node:test';
import { holdsRole } from './roles.ts';

test('admin holds every role, a role holds itself, read and unknown hold nothing else', () => {
	assert.equal(holdsRole('admin', 'trade'), true);
	assert.equal(holdsRole('Trade', 'trade'), true);
	assert.equal(holdsRole('operate', 'trade'), false);
	assert.equal(holdsRole('read', 'operate', 'trade'), false);
	assert.equal(holdsRole(undefined, 'operate'), false);
	assert.equal(holdsRole('del', 'operate'), false);
});
