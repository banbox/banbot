import assert from 'node:assert/strict';
import test from 'node:test';
import { createReceiptSession, operationReceipt } from './operation-receipt.ts';

test('close receipts distinguish partial submission, failure and a zero-count result', () => {
	assert.deepEqual(
		operationReceipt({ code: 200, closeNum: 2, failNum: 1, doneNum: 1, idempotent: true }, true),
		{ status: 'warning', replayed: true, counts: { close: 2, fail: 1, filled: 1 } }
	);
	assert.deepEqual(operationReceipt({ code: 200, failNum: 2 }, true), {
		status: 'error',
		replayed: false,
		counts: { close: 0, fail: 2, filled: 0 }
	});
	assert.deepEqual(operationReceipt({ code: 200 }, true), {
		status: 'success',
		replayed: false,
		counts: { close: 0, fail: 0, filled: 0 }
	});
});

test('receipts expose only vetted fields and distinguish authorization failures', () => {
	const secret = 'secret=private-fixture';
	assert.deepEqual(operationReceipt({ code: 403, msg: secret }), { status: 'forbidden' });
	assert.deepEqual(operationReceipt({ code: 500, msg: secret, idempotent: true }), {
		status: 'error'
	});
	assert.deepEqual(operationReceipt({ code: 200, closeNum: secret, doneNum: -1 }, true), {
		status: 'success',
		replayed: false,
		counts: { close: 0, fail: 0, filled: 0 }
	});
	assert.deepEqual(
		operationReceipt({ code: 200, idempotent: true, submitted: true, msg: secret }),
		{
			status: 'success',
			replayed: true
		}
	);
});

test('in-flight receipts expire on host, account or JWT changes and after teardown', () => {
	const account = { url: 'http://localhost:18720', account: 'paper', token: 'fixture-token' };
	const session = createReceiptSession();
	session.select(account);
	const stillCurrent = session.capture();
	assert.equal(session.select({ ...account }), false);
	assert.equal(stillCurrent(), true);

	for (const changed of [
		{ ...account, url: 'http://localhost:18721' },
		{ ...account, account: 'other' },
		{ ...account, token: 'new-token' },
		undefined
	]) {
		const beforeSwitch = session.capture();
		assert.equal(session.select(changed), true);
		assert.equal(beforeSwitch(), false);
		session.select(account);
		assert.equal(beforeSwitch(), false);
	}
});

test('a refused operation shows why, an internal failure does not', () => {
	assert.deepEqual(operationReceipt({ code: 400, serverMessage: 'open order disabled' }), {
		status: 'error',
		reason: 'open order disabled'
	});
	assert.deepEqual(operationReceipt({ code: 500, serverMessage: 'dial tcp 10.0.0.1: refused' }), {
		status: 'error'
	});
	assert.equal(
		operationReceipt({ code: 200, errMsg: 'order not found', failNum: 1 }, true).reason,
		'order not found'
	);
	assert.equal(operationReceipt({ code: 409, serverMessage: 'x'.repeat(300) }).reason.length, 201);
});
