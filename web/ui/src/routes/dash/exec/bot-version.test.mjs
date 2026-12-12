import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readBotVersion } from './bot-version.ts';

test('reads the selected robot version from the authenticated version path', async () => {
	const values = [];
	await readBotVersion(
		async (path) => {
			assert.equal(path, '/version');
			return { code: 200, version: '  v0.4.1-dev  ' };
		},
		new AbortController().signal,
		(value) => values.push(value)
	);
	assert.deepEqual(values, ['v0.4.1-dev']);
});

test('reports unavailable for errors and malformed successful responses', async () => {
	for (const response of [
		{ code: 401, version: 'v0.4.1' },
		{ code: 404 },
		{ code: 503 },
		{ code: 200, version: 4 },
		{ code: 200, version: ' ' }
	]) {
		const values = [];
		await readBotVersion(
			async () => response,
			new AbortController().signal,
			(value) => values.push(value)
		);
		assert.deepEqual(values, [null]);
	}
});

test('discards a late response after the robot selection changes', async () => {
	const previous = new AbortController();
	const values = [];
	const publish = (value) => values.push(value);
	const { promise, resolve } = Promise.withResolvers();
	const pending = readBotVersion(() => promise, previous.signal, publish);
	previous.abort();
	await readBotVersion(
		async () => ({ code: 200, version: 'new' }),
		new AbortController().signal,
		publish
	);
	resolve({ code: 200, version: 'old' });
	await pending;
	assert.deepEqual(values, ['new']);
});
