import assert from 'node:assert/strict';
import test from 'node:test';
import { loadComponents, settle } from './mount-helper.mjs';

const hostile = '<img src=x onerror=alert(1)> \u202Eevil';
const row = (id, error) => ({
	id,
	kind: 'posture',
	policy: 'p',
	instrument: '*',
	status: 'error',
	error,
	verdict: {},
	latency_ms: 1,
	asked_ms: 1
});
const rows = [
	row('a', `timeout: llm_models entry advisor: ${hostile}`),
	row('b', 'unauthorized'),
	row('c', hostile)
];

test('a decision error reads as label, code, isolated text and hint, in rows and detail', async () => {
	const { Stream, mount, unmount } = await loadComponents(['Stream']);
	globalThis.__adviceApi = {
		listDecisions: async () => ({ code: 200, items: rows }),
		getDecision: async (id) => ({ code: 200, items: rows.filter((r) => r.id === id) })
	};
	const target = document.body.appendChild(document.createElement('div'));
	const stream = mount(Stream, { target });
	await settle();
	const [coded, bare, plain] = target.querySelectorAll('li');
	assert.equal(coded.querySelector('code').textContent, 'timeout');
	assert.ok(!coded.textContent.includes('timeout: llm_models'), coded.textContent);
	assert.match(coded.textContent, /llm_models entry advisor: <img/);
	assert.equal(bare.querySelector('code').textContent, 'unauthorized');
	assert.ok(bare.querySelector('.bb-muted'), 'a hint for the code');
	assert.equal(plain.querySelector('code'), null);
	assert.equal(target.querySelector('img'), null);
	assert.ok(!target.textContent.includes('\u202E'));
	assert.ok([...coded.querySelectorAll('bdi')].some((n) => n.textContent.includes('⟨U+202E⟩')));

	coded.querySelector('button[aria-expanded]').click();
	await settle();
	const codes = [...coded.querySelectorAll('code')].map((n) => n.textContent);
	assert.deepEqual(codes, ['timeout', 'timeout']);
	assert.ok(!coded.textContent.includes('timeout: llm_models'));
	assert.equal(target.querySelector('img'), null);
	await unmount(stream);
});
