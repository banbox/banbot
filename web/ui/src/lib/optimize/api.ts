import { getApi, postApi, withData, type ApiResult } from '$lib/netio';

type Result<T> = ApiResult & { data?: T };

export type Task = {
	id: number;
	strategy: string;
	status: number;
	progress: number;
	created_ms: number;
	error?: string;
};

export type Metrics = {
	return: number | null;
	drawdown: number | null;
	orders: number;
	sharpe: number | null;
	/** Steady score; absent from trials recorded before it existed. */
	steady?: number | null;
};
export type Metric = keyof Metrics;
export type Trial = {
	id: string;
	group: string;
	start_ms: number;
	end_ms: number;
	status: 'ok' | 'failed' | 'insufficient';
	params: Record<string, number>;
	score?: number;
	metrics?: Metrics;
	error?: string;
};
export type RollingWindow = {
	train_start_ms: number;
	train_end_ms: number;
	test_end_ms: number;
	status: 'ok' | 'skipped';
	policies?: Record<string, Record<string, number>>;
	cumulative?: Metrics;
	test_orders: number;
};

export type Parameter = { min: number; max: number } | { values: number[] };
export type Request = {
	strategy: string;
	sampler: string;
	rounds: number;
	concurrency: number;
	picker: string;
	review_period: string;
	run_period: string;
	parameters: Record<string, Parameter>;
	source_task_id?: number;
	paths?: string[];
	configs?: Record<string, string>;
};
export type Results = { task: Task; trials: Trial[]; windows: RollingWindow[] };

export const getOptions = (): Promise<Result<{ samplers: string[]; pickers: string[] }>> =>
	withData(getApi('/dev/opt_options'));
export const getStrategies = async (): Promise<Result<string[]>> => {
	const rsp = await getApi('/dev/available_strats');
	return { ...rsp, data: rsp.strategies ?? [] } as Result<string[]>;
};
export const listTasks = (): Promise<Result<Task[]>> =>
	withData(getApi('/dev/opt_tasks', { limit: 100 }), (rsp) => rsp.items as Task[]);
// Trials and windows arrive in pages that advance together behind one cursor; read them all.
export const getTrials = async (id: number): Promise<Result<Results>> => {
	let merged: Results | undefined;
	let cursor: string | undefined;
	for (;;) {
		const rsp = await getApi('/dev/opt_trials', { task_id: id, limit: 500, cursor });
		if (rsp.code !== 200) return rsp;
		const page = rsp as unknown as Results & { next_cursor?: string };
		merged = merged
			? {
					...page,
					trials: [...merged.trials, ...page.trials],
					windows: [...merged.windows, ...page.windows]
				}
			: page;
		if (!page.next_cursor) return { ...rsp, data: merged };
		cursor = page.next_cursor;
	}
};
export const submitRun = (input: Request): Promise<Result<{ task_id: number }>> =>
	withData(postApi('/dev/run_optimize', input));
export const cancelRun = (id: number) => postApi('/dev/cancel_optimize', { id });
export const getTrialDetail = (
	id: number,
	trial: string
): Promise<Result<Record<string, unknown>>> =>
	getApi('/dev/opt_trial_detail', { task_id: id, trial });
