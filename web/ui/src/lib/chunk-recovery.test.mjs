import assert from 'node:assert/strict';
import test from 'node:test';
import { chunkRecovery, RELOAD_GRACE_MS } from './chunk-recovery.ts';

function harness(answer = true) {
	const values = new Map();
	const h = { asked: 0, reloads: 0, now: 1_000_000 };
	h.make = (
		storage = () => ({ getItem: (k) => values.get(k), setItem: (k, v) => values.set(k, v) })
	) =>
		chunkRecovery({
			ask: async () => (h.asked++, answer),
			reload: () => h.reloads++,
			storage,
			now: () => h.now
		});
	return h;
}

test('asks once for simultaneous failures and reloads on yes', async () => {
	const h = harness();
	const recover = h.make();
	await Promise.all([recover(), recover(), recover()]);
	assert.deepEqual([h.asked, h.reloads], [1, 1]);
});

test('a failure right after the reload does not loop', async () => {
	const h = harness();
	await h.make()();
	const afterReload = h.make(); // a new page, the same session storage
	await afterReload();
	assert.deepEqual([h.asked, h.reloads], [1, 1]);
	h.now += RELOAD_GRACE_MS;
	await afterReload();
	assert.deepEqual([h.asked, h.reloads], [2, 2]);
});

test('no reload on no, and a later failure may ask again', async () => {
	const h = harness(false);
	const recover = h.make();
	await recover();
	await recover();
	assert.deepEqual([h.asked, h.reloads], [2, 0]);
});

test('blocked storage still asks and reloads', async () => {
	const h = harness();
	await h.make(() => {
		throw new Error('blocked');
	})();
	assert.deepEqual([h.asked, h.reloads], [1, 1]);
});
