import assert from 'node:assert/strict';
import test from 'node:test';
import { canResumeAccountRequest } from './request-account.ts';

const empty = { url: '', account: '', token: '' };
const active = { url: 'http://localhost:18720', account: 'paper', token: 'fixture-token' };

test('only reads can wait for the first selected dashboard account', () => {
	assert.equal(canResumeAccountRequest(true, empty, active), true);
	assert.equal(canResumeAccountRequest(false, empty, active), false);
	assert.equal(canResumeAccountRequest(true, empty, { ...active, token: '' }), false);
});

test('queued requests cannot follow a change of account, host or token', () => {
	assert.equal(canResumeAccountRequest(false, active, { ...active }), true);
	for (const selected of [
		{ ...active, account: 'other' },
		{ ...active, url: 'http://localhost:18721' },
		{ ...active, token: 'new' }
	]) {
		assert.equal(canResumeAccountRequest(true, active, selected), false);
	}
});
