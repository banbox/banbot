import assert from 'node:assert/strict';
import test from 'node:test';
import { countPending } from './pending.ts';

test('only undecided approvals are counted', () => {
	assert.equal(countPending(undefined), 0);
	assert.equal(
		countPending([{ status: 'pending' }, { status: 'approved' }, { status: 'pending' }]),
		2
	);
});
