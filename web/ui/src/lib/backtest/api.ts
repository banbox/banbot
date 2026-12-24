import { getApi, postApi, withData as asData } from '$lib/netio';
import type { BtTask } from '$lib/dev/types';
import { readSignalPage, type SignalQuery } from './signals';

export const cancelled = 5;
export { compareLimit } from './comparison';
export const isActive = (status: number) => status === 1 || status === 2;

export type BacktestTask = BtTask & {
	batchId?: string;
	batchSize?: number;
	batchParams?: Record<string, number>;
};

export interface ComparisonTask {
	id: number;
	status: number;
	inputs: Record<string, unknown>;
	metrics: Record<string, number | null>;
	hasAssets: boolean;
	no_data?: boolean;
}

export const backtestSnapshot = (taskID: string, config = false) =>
	asData(getApi('/dev/backtest_snapshot', { task_id: taskID, config }));
export const cancelBacktest = (taskID: number) =>
	asData(postApi('/dev/cancel_backtest', { task_id: taskID }));
export const rerunBacktest = (taskID: string) =>
	asData(postApi('/dev/rerun_backtest', { task_id: Number(taskID) }));
export const submitGrid = (body: {
	configs: Record<string, string>;
	paths: string[];
	separate: boolean;
	grid: unknown;
}) => asData(postApi('/dev/run_backtest_grid', body));
export const compareMetrics = (ids: string) => asData(getApi('/dev/compare_metrics', { ids }));
export type DeterminismResult = {
	version: number;
	equal: boolean;
	difference?: {
		path: string;
		left: { json: string; truncated?: boolean } | null;
		right: { json: string; truncated?: boolean } | null;
	};
};
export const compareBacktestResults = (left: number, right: number) =>
	asData(getApi('/dev/compare_backtest_results', { left_task_id: left, right_task_id: right }));
export const backtestBatch = (batchID: string) =>
	asData(getApi('/dev/backtest_batch', { batch_id: batchID }), (rsp) => rsp.ids);

export async function backtestSignals(query: SignalQuery, cursor?: string, limit = 100) {
	return readSignalPage(await getApi('/dev/bt_signals', { ...query, cursor, limit }), cursor);
}
