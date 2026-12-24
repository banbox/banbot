export const checkNames = ['data_dir', 'database', 'market_data', 'strategy', 'backtest'] as const;
export type CheckState = 'ready' | 'missing' | 'error' | 'blocked';
type TaskKind = 'backtest' | 'download';
type Task = { kind: TaskKind; id: string };
type Status = Record<(typeof checkNames)[number], CheckState> & {
	workspace: string;
	setupOnly: boolean;
	setupReason?: string;
	latestBacktest?: Task;
};
type Request = (path: string, query?: Record<string, string>) => Promise<unknown>;
type TaskStorage = Pick<Storage, 'getItem' | 'setItem'>;

export const taskStorageKey = 'banbot.dev.onboarding.task';
export const browserTaskStorage: TaskStorage = {
	getItem: (key) => window.localStorage.getItem(key),
	setItem: (key, value) => window.localStorage.setItem(key, value)
};
const states: readonly unknown[] = ['ready', 'missing', 'error', 'blocked'];
const taskRoutes = {
	backtest: { page: '/backtest/item', api: '/dev/backtest_snapshot', query: 'task_id' },
	download: { page: '/data/download', api: '/dev/download_task', query: 'id' }
} as const;

function record(value: unknown): Record<string, unknown> | undefined {
	return value && typeof value === 'object' && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

function taskID(value: unknown): string | undefined {
	if (typeof value !== 'string' && typeof value !== 'number') return;
	const id = String(value);
	if (/^[1-9][0-9]*$/.test(id) && Number.isSafeInteger(Number(id))) return id;
}

export function readOnboardingStatus(response: unknown): Status | undefined {
	const data = record(response);
	if (
		!data ||
		data.code !== 200 ||
		typeof data.workspace_id !== 'string' ||
		!/^[a-zA-Z0-9_-]{1,128}$/.test(data.workspace_id) ||
		!checkNames.every((name) => states.includes(data[name])) ||
		(data.setup_only !== undefined && typeof data.setup_only !== 'boolean')
	)
		return;

	const latestID = taskID(data.latest_backtest_id);
	return {
		workspace: data.workspace_id,
		setupOnly: data.setup_only === true,
		setupReason: typeof data.setup_reason === 'string' ? data.setup_reason : undefined,
		data_dir: data.data_dir as CheckState,
		database: data.database as CheckState,
		market_data: data.market_data as CheckState,
		strategy: data.strategy as CheckState,
		backtest: data.backtest as CheckState,
		latestBacktest: latestID ? { kind: 'backtest', id: latestID } : undefined
	};
}

export function taskAtRoute(
	route: string | null,
	query: Pick<URLSearchParams, 'get' | 'getAll' | 'has'>
): Task | undefined {
	const id = taskID(query.get('id'));
	if (!id || query.getAll('id').length !== 1) return;
	if (route === '/(dev)/data/download') return { kind: 'download', id };
	if (route === '/(dev)/backtest/item' && !query.has('optimization') && !query.has('trial')) {
		return { kind: 'backtest', id };
	}
}

function storedTask(storage: TaskStorage, workspace: string): Task | undefined {
	try {
		const value = record(JSON.parse(storage.getItem(taskStorageKey) ?? 'null'));
		if (!value || Object.keys(value).length !== 3 || value.workspace !== workspace) return;
		const id = taskID(value.id);
		if (id && (value.kind === 'backtest' || value.kind === 'download'))
			return { kind: value.kind, id };
	} catch {
		// Storage can be unavailable or contain an invalid record.
	}
}

async function taskExists(request: Request, task: Task): Promise<boolean> {
	const route = taskRoutes[task.kind];
	const response = record(await request(route.api, { [route.query]: task.id }));
	return response?.code === 200 && taskID(response?.id) === task.id;
}

export async function rememberOnboardingTask(
	request: Request,
	storage: TaskStorage,
	task: Task,
	active: () => boolean
) {
	const status = readOnboardingStatus(await request('/dev/onboarding/status'));
	if (!active() || !status || status.setupOnly || !taskID(task.id)) return;
	if (!(await taskExists(request, task)) || !active()) return;
	try {
		storage.setItem(
			taskStorageKey,
			JSON.stringify({ workspace: status.workspace, kind: task.kind, id: task.id })
		);
	} catch {
		// The task page remains usable when storage is unavailable.
	}
}

export async function continuationTask(
	request: Request,
	storage: TaskStorage,
	status: Status,
	active: () => boolean
): Promise<Task | undefined> {
	if (status.setupOnly || !active()) return;
	const saved = storedTask(storage, status.workspace);
	if (saved && (await taskExists(request, saved))) return active() ? saved : undefined;
	const latest = status.latestBacktest;
	if (!active() || !latest || (saved?.kind === latest.kind && saved.id === latest.id)) return;
	if ((await taskExists(request, latest)) && active()) return latest;
}

export function onboardingTaskHref(task: Task): string {
	return `${taskRoutes[task.kind].page}?${new URLSearchParams({ id: task.id })}`;
}
