import assert from 'node:assert/strict';
import test from 'node:test';
import {
	continuationTask,
	onboardingTaskHref,
	readOnboardingStatus,
	rememberOnboardingTask,
	taskAtRoute,
	taskStorageKey
} from './onboarding.ts';

const flat = {
	code: 200,
	workspace_id: 'workspace-a',
	data_dir: 'ready',
	database: 'error',
	market_data: 'blocked',
	strategy: 'missing',
	backtest: 'missing'
};
const status = readOnboardingStatus(flat);
const active = () => true;
const download = { kind: 'download', id: '7' };
const saved = { workspace: status.workspace, ...download };

function storage(initial) {
	const items = new Map([[taskStorageKey, JSON.stringify(initial)]]);
	return {
		getItem: (key) => items.get(key) ?? null,
		setItem: (key, value) => items.set(key, value)
	};
}

test('reads the flat status and rejects unrecognized or unauthorized responses', () => {
	assert.equal(status.market_data, 'blocked');
	assert.equal(status.database, 'error');
	assert.equal(readOnboardingStatus({ ...flat, setup_only: true }).setupOnly, true);
	for (const result of [
		{ code: 200, data: flat },
		{ ...flat, code: 401 },
		{ ...flat, code: 403 },
		{ ...flat, workspace_id: '' },
		{ ...flat, workspace_id: 'https://example.test' },
		{ ...flat, database: 'postgres://example.test' },
		{ ...flat, setup_only: 'true' }
	]) {
		assert.equal(readOnboardingStatus(result), undefined);
	}
});

test('extracts numeric IDs from existing task routes and reconstructs fixed paths', () => {
	const params = (text) => new URLSearchParams(text);
	assert.deepEqual(taskAtRoute('/(dev)/data/download', params('id=7')), download);
	const backtest = taskAtRoute('/(dev)/backtest/item', params('id=20'));
	assert.equal(onboardingTaskHref(backtest), '/backtest/item?id=20');
	assert.equal(onboardingTaskHref(download), '/data/download?id=7');
	for (const query of [
		'id=0',
		'id=-1',
		'id=1.2',
		'id=7&id=8',
		'id=9007199254740993',
		'id=%2F%2Fexample.test',
		'id=7&optimization=1&trial=2'
	]) {
		assert.equal(taskAtRoute('/(dev)/backtest/item', params(query)), undefined);
	}
	assert.equal(taskAtRoute('/dash/order', params('id=7')), undefined);
});

test('persists only workspace, ID and task kind after an authorized lookup', async () => {
	const store = storage(null);
	const calls = [];
	const request = async (path, query) => {
		calls.push([path, query]);
		return query ? { code: 200, data: { id: 7, pairs: 'BTC/USDT', url: 'ignored' } } : flat;
	};
	await rememberOnboardingTask(request, store, download, active);
	assert.deepEqual(calls, [
		['/dev/onboarding/status', undefined],
		['/dev/download_task', { id: '7' }]
	]);
	assert.deepEqual(JSON.parse(store.getItem(taskStorageKey)), saved);
});

test('refuses to remember failed, mismatched or stale lookups', async () => {
	for (const result of [{ code: 403 }, { code: 404 }, { code: 200, data: { id: 8 } }]) {
		const store = storage(null);
		await rememberOnboardingTask(
			async (_path, query) => (query ? result : flat),
			store,
			download,
			active
		);
		assert.equal(store.getItem(taskStorageKey), 'null');
	}
	let current = true;
	const store = storage(null);
	await rememberOnboardingTask(
		async (_path, query) => {
			if (!query) return flat;
			current = false;
			return { code: 200, data: { id: 7 } };
		},
		store,
		download,
		() => current
	);
	assert.equal(store.getItem(taskStorageKey), 'null');
});

test('validates a saved task before resuming and uses the latest backtest as fallback', async () => {
	const latest = readOnboardingStatus({ ...flat, latest_backtest_id: 19 });
	const calls = [];
	const request = async (path, query) => {
		calls.push([path, query]);
		return { code: 200, data: { id: Number(query.id ?? query.task_id) } };
	};
	assert.deepEqual(await continuationTask(request, storage(saved), latest, active), download);
	assert.deepEqual(calls.splice(0), [['/dev/download_task', { id: '7' }]]);
	for (const item of [
		{ ...saved, workspace: 'workspace-b' },
		{ ...saved, href: 'https://example.test' }
	]) {
		assert.deepEqual(await continuationTask(request, storage(item), latest, active), {
			kind: 'backtest',
			id: '19'
		});
		assert.deepEqual(calls.splice(0), [['/dev/backtest_snapshot', { task_id: '19' }]]);
	}
	assert.deepEqual(
		await continuationTask(
			async (path, query) => (path.includes('download') ? { code: 404 } : request(path, query)),
			storage(saved),
			latest,
			active
		),
		{ kind: 'backtest', id: '19' }
	);
	assert.equal(
		await continuationTask(async () => ({ code: 401 }), storage(saved), latest, active),
		undefined
	);
});

test('handles setup-only, inactive pages and unavailable browser storage', async () => {
	const unavailable = {
		getItem: () => {
			throw Error('storage disabled');
		},
		setItem: () => {
			throw Error('storage disabled');
		}
	};
	const request = async (_path, query) => (query ? { code: 200, data: { id: 7 } } : flat);
	assert.equal(await continuationTask(request, unavailable, status, active), undefined);
	assert.equal(
		await continuationTask(request, storage(saved), { ...status, setupOnly: true }, active),
		undefined
	);
	assert.equal(await continuationTask(request, storage(saved), status, () => false), undefined);
	await rememberOnboardingTask(request, unavailable, download, active);
});
