import assert from 'node:assert/strict';
import test from 'node:test';
import { unreadTracker } from './unread.ts';

const memory = () => {
	let value = null;
	return { get: () => value, set: (next) => (value = next) };
};
const run = (last_seq, running = false) => [{ id: 'a', last_seq, running }];

test('a run that finishes while the drawer is closed is unread until it is opened', () => {
	const check = unreadTracker(memory());
	// What is already there on the first look is not news.
	assert.equal(check(run(5), false), false);
	assert.equal(check(run(6, true), false), false);
	assert.equal(check(run(9), false), true);
	assert.equal(check(run(9), true), false);
	assert.equal(check(run(9), false), false);
});

test('what finished while the drawer was open is read when it closes', () => {
	const check = unreadTracker(memory());
	check(run(2), false);
	check(run(2), true);
	assert.equal(check(run(7), false), false);
	assert.equal(check(run(8), false), true);
});

test('a run still going when the drawer closes is unread when it ends, also after a reload', () => {
	const storage = memory();
	const check = unreadTracker(storage);
	check(run(2), false);
	check(run(3, true), true);
	assert.equal(check(run(4, true), false), false);
	assert.equal(unreadTracker(storage)(run(6), false), true);
});

test('unreadable storage starts over', () => {
	const check = unreadTracker({ get: () => '{', set: () => {} });
	assert.equal(check(run(3), false), false);
});
