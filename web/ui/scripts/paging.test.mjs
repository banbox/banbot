import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';
import { get, writable } from 'svelte/store';
import { loadAllPages, loadMore } from '../src/lib/dash/paging.ts';

const page = (items, next, extra = {}) => ({ code: 200, items, next_cursor: next, ...extra });

test('loadAllPages follows next_cursor and keeps the fields of the first page', async () => {
	const calls = [];
	const pages = {
		undefined: page([1, 2], 'a', { pending_count: 7 }),
		a: page([3, 4], 'b', { pending_count: 0 }),
		b: page([5])
	};
	const out = await loadAllPages(async (cursor) => {
		calls.push(cursor);
		return pages[cursor];
	});
	assert.deepEqual(calls, [undefined, 'a', 'b']);
	assert.deepEqual(out.items, [1, 2, 3, 4, 5]);
	assert.equal(out.pending_count, 7);
	assert.equal(out.next_cursor, undefined);
});

test('loadAllPages returns a failed first page and keeps the items of earlier pages on a later failure', async () => {
	const failed = { code: 500, msg: 'down' };
	assert.equal(await loadAllPages(async () => failed), failed);
	const out = await loadAllPages(async (cursor) => (cursor ? { code: 502 } : page([1], 'a')));
	assert.deepEqual(out.items, [1]);
	assert.equal(out.next_cursor, 'a', 'the failed page stays reachable');
});

test('loadAllPages stops at a repeating cursor and at the page budget', async () => {
	let calls = 0;
	const loop = await loadAllPages(async () => {
		calls++;
		return page([calls], 'same');
	});
	assert.equal(calls, 2, 'a cursor seen twice ends the list');
	assert.deepEqual(loop.items, [1, 2]);

	calls = 0;
	const budget = await loadAllPages(async () => {
		calls++;
		return page([calls], `c${calls}`);
	}, 3);
	assert.equal(calls, 3);
	assert.deepEqual(budget.items, [1, 2, 3]);
	assert.equal(budget.next_cursor, 'c3');

	const rest = await loadMore(budget, budget.items, 'c3', async (cursor) =>
		cursor === 'c3' ? page([4]) : { code: 404 }
	);
	assert.deepEqual(rest.items, [1, 2, 3, 4]);
	assert.equal(rest.next_cursor, undefined);
});

test('the approval list loads every page, and loadMoreApprovals continues a cut list', async () => {
	const account = { url: 'https://bot.example', account: 'first', token: 'ticket' };
	const acc = writable(account);
	const head = { code: 200, enabled: true, can_approve: true, can_verify: false, pending_count: 3 };
	const requests = [];
	let total = 3;
	globalThis.approvalTestApi = {
		acc,
		getAccApi: async (path, query) => {
			requests.push([path, query?.cursor]);
			const n = query?.cursor ? Number(query.cursor) : 0;
			const last = n + 1 >= total;
			return { ...head, items: [{ id: `id${n}` }], next_cursor: last ? undefined : String(n + 1) };
		},
		postAccApi: async () => ({ code: 200 })
	};
	const approvalModule = new URL('../src/lib/dash/approvals.ts', import.meta.url);
	const hooks = registerHooks({
		resolve(specifier, context, nextResolve) {
			if (context.parentURL === approvalModule.href) {
				if (specifier === '$lib/netio' || specifier === './store') {
					const mock = 'export const { acc, getAccApi, postAccApi } = globalThis.approvalTestApi;';
					return { url: 'data:text/javascript,' + encodeURIComponent(mock), shortCircuit: true };
				}
				if (specifier === './request-account' || specifier === './paging')
					return nextResolve(specifier + '.ts', context);
			}
			return nextResolve(specifier, context);
		}
	});
	try {
		const { approvalList, refreshApprovals, loadMoreApprovals } = await import(approvalModule.href);
		await refreshApprovals();
		assert.deepEqual(
			get(approvalList).data.items.map((item) => item.id),
			['id0', 'id1', 'id2']
		);
		assert.equal(get(approvalList).data.next_cursor, undefined);
		assert.deepEqual(requests, [
			['/approvals', undefined],
			['/approvals', '1'],
			['/approvals', '2']
		]);

		// a list longer than the page budget stays reachable through the cursor
		total = 25;
		requests.length = 0;
		await refreshApprovals();
		const cut = get(approvalList).data;
		assert.equal(cut.items.length, 20);
		assert.equal(cut.next_cursor, '20');
		await loadMoreApprovals();
		const full = get(approvalList).data;
		assert.equal(full.items.length, 25);
		assert.equal(full.next_cursor, undefined);
		assert.equal(full.pending_count, 3);
	} finally {
		hooks.deregister();
		delete globalThis.approvalTestApi;
	}
});
