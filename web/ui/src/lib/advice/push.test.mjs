import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test, { after } from 'node:test';
import { loadComponents, settle } from './mount-helper.mjs';

const hostile = '<img src=x onerror=alert(1)>';
const usage = { calls: 0, known: true, tokens: 0, usd: 0 };
const status = (source) => ({
	enabled: true,
	mode: 'paper',
	posture_source: source,
	posture: { every_ms: 3_600_000, ttl_ms: 7_200_000, policies: ['trend', hostile], source },
	limits: {},
	usage,
	shared_usage: usage,
	failures: 0,
	skipped_ticks: 0,
	postures: []
});

const page = fileURLToPath(new URL('../../routes/dash/advice/+page.svelte', import.meta.url));
let lib;
// a failed test must not leave the page's timers running
const closers = [];
after(() => Promise.all(closers.splice(0).map((close) => close())));
const pushes = [];
let reply = { code: 200, id: 'r9', mode: 'push' };

async function open(source, role) {
	lib ??= await loadComponents(['PushForm'], { Page: page, store: '$lib/dash/store' });
	globalThis.__adviceApi = {
		getStatus: async () => ({ code: 200, ...status(source) }),
		listDecisions: async () => ({ code: 200, items: [] }),
		getScore: async () => ({ code: 200, groups: [], min_samples: 30 }),
		pushPosture: async (body) => (pushes.push(body), reply)
	};
	lib.store.acc.update((a) => ({ ...a, role }));
	const target = document.body.appendChild(document.createElement('div'));
	const component = lib.mount(lib.Page.default, { target });
	await settle();
	const form = () => target.querySelector('#advice-policies')?.closest('form');
	let open = true;
	const close = async () => {
		if (!open) return;
		open = false;
		await lib.unmount(component);
		target.remove();
	};
	closers.push(close);
	return { target, form, close };
}

function fill(form, label, value) {
	const field = [...form.querySelectorAll('label')].find(
		(l) => l.querySelector('span').textContent.trim() === label
	);
	const input = field.querySelector('input, select');
	input.value = value;
	input.dispatchEvent(
		new Event(input.tagName === 'SELECT' ? 'change' : 'input', { bubbles: true })
	);
	return field;
}

test('only an admin of a push robot gets the form', async () => {
	for (const [source, role, shown] of [
		['push', 'admin', true],
		['push', 'trade', false],
		['builtin', 'admin', false]
	]) {
		const view = await open(source, role);
		assert.equal(!!view.form(), shown, `${source} ${role}`);
		await view.close();
	}
});

test('the push form validates, confirms in escaped text and shows the refusal', async () => {
	const view = await open('push', 'admin');
	const form = view.form();
	const send = async () => {
		form.querySelector('button[type=submit]').click();
		await settle();
	};
	let dialogs = [];
	const unsubscribe = lib.modals.subscribe((v) => (dialogs = v));

	assert.deepEqual(
		[...form.querySelectorAll('#advice-policies option')].map((o) => o.value),
		['trend', hostile]
	);
	fill(form, 'Policy (run_policy name)', hostile);
	fill(form, 'Reason (one line, at most 300 characters)', 'calm');
	const ttl = fill(form, 'Valid for (minutes, at most posture.ttl)', '121');
	await send();
	assert.match(ttl.querySelector('[role=alert]').textContent, /at most 120/);
	assert.equal(dialogs.length, 0);

	fill(form, 'Valid for (minutes, at most posture.ttl)', '120');
	await send();
	await send(); // a second submit while the question is open asks nothing more
	assert.equal(dialogs.length, 1);
	// the shared dialog renders its text as HTML
	const box = document.createElement('div');
	box.innerHTML = dialogs[0].text;
	assert.equal(box.querySelector('img'), null);
	assert.ok(box.textContent.includes(hostile));
	assert.match(box.textContent, /replaces the previous posture you pushed/);
	assert.match(box.textContent, /valid 120 minutes \(mode paper\)/);
	dialogs[0].resolve('cancel');
	await settle();
	assert.equal(pushes.length, 0);

	for (const code of [403, 409, 400, 429]) {
		reply = { code, msg: `refused ${code} ${hostile}` };
		await send();
		dialogs[0].resolve('confirm');
		await settle();
		const alert = form.querySelector('p[role=alert]');
		assert.ok(alert.textContent.includes(`refused ${code} ${hostile}`), alert.textContent);
		assert.equal(form.querySelector('img'), null);
	}
	assert.equal(pushes.length, 4);
	assert.equal(pushes[0].policy, hostile);
	assert.equal(pushes[0].ttl_ms, 7_200_000);

	reply = { code: 200, id: 'r9', mode: 'push' };
	await send();
	dialogs[0].resolve('confirm');
	await settle();
	assert.equal(form.querySelector('p[role=alert]'), null);
	assert.match(form.querySelector('p[role=status]').textContent, /r9/);
	unsubscribe();
	await view.close();
});
