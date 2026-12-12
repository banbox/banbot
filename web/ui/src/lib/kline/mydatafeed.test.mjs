import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import { test } from 'node:test';

const sockets = [];
class TestSocket {
	closed = false;
	send() {}
	close() {
		this.closed = true;
	}
	push() {
		this.onmessage?.({
			data: JSON.stringify({
				topic: 'series',
				data: {
					series: [{ TimeMS: 1000, Values: { open: 1, high: 1, low: 1, close: 1 } }],
					secs: 60,
					upd: 5
				}
			})
		});
	}
	constructor() {
		sockets.push(this);
	}
}

const modules = {
	'../netio': 'export const getApi = () => {}',
	'$lib/stores/site':
		'export const site = { subscribe(fn) { fn({ apiHost: "", liveChart: false }); return () => {}; } }',
	'$lib/dash/store': 'export const acc = { subscribe(fn) { fn({}); return () => {}; } }'
};
const hooks = registerHooks({
	resolve(specifier, context, nextResolve) {
		if (context.parentURL?.endsWith('/mydatafeed.ts')) {
			if (Object.hasOwn(modules, specifier)) {
				return {
					shortCircuit: true,
					url: 'data:text/javascript,' + encodeURIComponent(modules[specifier])
				};
			}
			if (specifier === './auth') return nextResolve('./auth.ts', context);
		}
		return nextResolve(specifier, context);
	}
});
const { default: MyDatafeed } = await import('./mydatafeed.ts');
hooks.deregister();

test('reloading the same ticker replaces the old chart callback and closes its socket', (t) => {
	const originalSocket = globalThis.WebSocket;
	globalThis.WebSocket = TestSocket;
	globalThis.window = { location: { origin: 'http://localhost:8000' } };
	t.after(() => {
		globalThis.WebSocket = originalSocket;
		delete globalThis.window;
	});
	const feed = new MyDatafeed();
	const symbol = { exchange: 'fixture', ticker: 'AAA/BBB' };
	const updates = [];
	feed.subscribe(symbol, () => updates.push('first'));
	const first = sockets.at(-1);
	first.push();
	feed.subscribe(symbol, () => updates.push('second'));
	const second = sockets.at(-1);
	assert.notEqual(second, first);
	assert.equal(first.closed, true);
	first.push();
	second.push();
	feed.unsubscribe();
	assert.equal(second.closed, true);
	second.push();
	assert.deepEqual(updates, ['first', 'second']);
});
