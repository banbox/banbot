import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';
import { get, writable } from 'svelte/store';
import { canVerifyApproval, canRejectApproval } from '../src/lib/dash/approval-reconciliation.ts';

const needsReview = {
	conclusion: 'needs_review',
	checked_at_ms: 1_800_000_000_000,
	source: 'insufficient_evidence'
};

test('manual verification requires explicit permission and an unverified needs-review conclusion', () => {
	assert.equal(canVerifyApproval(true, needsReview), true);
	assert.equal(canVerifyApproval(false, needsReview), false);
	assert.equal(canVerifyApproval(undefined, needsReview), false);
	assert.equal(canVerifyApproval(true), false);
	assert.equal(canVerifyApproval(true, { ...needsReview, conclusion: 'executed' }), false);
	assert.equal(canVerifyApproval(true, { ...needsReview, conclusion: 'not_executed' }), false);
	assert.equal(canVerifyApproval(true, { ...needsReview, verified_by: 'admin' }), false);
	assert.equal(
		canVerifyApproval(true, { ...needsReview, verified_at_ms: needsReview.checked_at_ms }),
		false
	);
});

test('the approval API keeps verification available during a block and ignores stale list responses', async () => {
	const account = { url: 'https://bot.example', account: 'first', token: 'ticket' };
	const acc = writable(account);
	const list = {
		code: 200,
		enabled: true,
		can_approve: false,
		can_verify: true,
		pending_count: 0,
		items: []
	};
	const item = {
		code: 200,
		id: '123',
		preview: {},
		reconciliation: { ...needsReview, verified_by: 'admin' }
	};
	const posts = [];
	let getList = async () => list;

	globalThis.approvalTestApi = {
		acc,
		getAccApi: () => getList(),
		postAccApi: async (path, body) => {
			posts.push({ path, body });
			return item;
		}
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
		const { approvalList, decideApproval, refreshApprovals, resetApprovals } = await import(
			approvalModule.href
		);
		await refreshApprovals();
		const permissions = get(approvalList).data;
		assert.equal(permissions.can_approve, false);
		assert.equal(canVerifyApproval(permissions.can_verify, needsReview), true);

		assert.deepEqual(await decideApproval('123', 'verify', 'dashboard-password'), {
			code: 200,
			msg: '',
			item
		});
		assert.deepEqual(posts, [
			{ path: '/approval/verify', body: { id: '123', password: 'dashboard-password' } }
		]);
		assert.equal(canVerifyApproval(permissions.can_verify, item.reconciliation), false);

		let finishOldList;
		getList = () =>
			new Promise((resolve) => {
				finishOldList = resolve;
			});
		const oldRefresh = refreshApprovals();
		acc.set({ ...account, account: 'second' });
		resetApprovals();
		getList = async () => ({ ...list, can_verify: false });
		await refreshApprovals();
		finishOldList(list);
		await oldRefresh;
		assert.equal(get(approvalList).data.can_verify, false);
	} finally {
		hooks.deregister();
		delete globalThis.approvalTestApi;
	}
});

test('an administrator can still reject while approvals are blocked', () => {
	// kill switch tripped: can_approve is false for everyone, can_verify still marks the administrator
	const blocked = { can_approve: false, can_verify: true };
	assert.equal(canRejectApproval(blocked, 'pending', 'ban', 'guest'), true);
	assert.equal(canRejectApproval(blocked, 'pending', 'guest', 'guest'), false);
	assert.equal(canRejectApproval(blocked, 'succeeded', 'ban', 'guest'), false);
	assert.equal(
		canRejectApproval({ can_approve: false, can_verify: false }, 'pending', 'trader', 'guest'),
		false
	);
	assert.equal(canRejectApproval(undefined, 'pending', 'ban', 'guest'), false);
});
