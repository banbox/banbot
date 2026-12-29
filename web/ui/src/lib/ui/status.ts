/**
 * 后端原值到统一键的归一化（纯函数，无依赖，供 StatusBadge / EnvBadge / SideTag 与页面共用）。
 * 本地化文案与颜色在对应组件里按键映射。
 */

export type StatusKey =
	'ok' | 'running' | 'pending' | 'warn' | 'error' | 'idle' | 'done' | 'canceled';

const STATUS_ALIASES: Record<string, StatusKey> = {
	ok: 'ok',
	normal: 'ok',
	healthy: 'ok',
	success: 'ok',
	succeeded: 'ok',
	connected: 'ok',
	running: 'running',
	run: 'running',
	active: 'running',
	started: 'running',
	in_progress: 'running',
	processing: 'running',
	pending: 'pending',
	waiting: 'pending',
	queued: 'pending',
	created: 'pending',
	starting: 'pending',
	warn: 'warn',
	warning: 'warn',
	degraded: 'warn',
	stalled: 'warn',
	error: 'error',
	err: 'error',
	failed: 'error',
	fail: 'error',
	failure: 'error',
	rejected: 'error',
	abnormal: 'error',
	disconnected: 'error',
	idle: 'idle',
	paused: 'idle',
	stopped: 'idle',
	disabled: 'idle',
	inactive: 'idle',
	canceled: 'canceled',
	cancelled: 'canceled',
	done: 'done',
	finished: 'done',
	completed: 'done',
	complete: 'done',
	closed: 'done'
};

/** 状态原值 -> 统一键；无法识别返回 null（调用方显示原文） */
export function normalizeStatus(raw: unknown): StatusKey | null {
	const key = String(raw ?? '')
		.trim()
		.toLowerCase()
		.replace(/[\s-]+/g, '_');
	return STATUS_ALIASES[key] ?? null;
}

export type EnvKey = 'prod' | 'dry_run' | 'test';

/** 账户环境原值 -> prod / dry_run / test；无法识别返回 null */
export function normalizeEnv(raw: unknown): EnvKey | null {
	const key = String(raw ?? '')
		.trim()
		.toLowerCase()
		.replace(/[\s-]+/g, '_');
	if (['prod', 'production', 'live', 'real'].includes(key)) return 'prod';
	if (['dry_run', 'dryrun', 'paper', 'sim', 'simulation', 'mock'].includes(key)) return 'dry_run';
	if (['test', 'testnet', 'sandbox', 'demo'].includes(key)) return 'test';
	return null;
}

export type SideKey = 'long' | 'short' | 'buy' | 'sell';

/** 方向原值 -> long / short / buy / sell；无法识别返回 null */
export function normalizeSide(raw: unknown): SideKey | null {
	const key = String(raw ?? '')
		.trim()
		.toLowerCase();
	if (['long', 'l'].includes(key)) return 'long';
	if (['short', 's'].includes(key)) return 'short';
	if (['buy', 'bid'].includes(key)) return 'buy';
	if (['sell', 'ask'].includes(key)) return 'sell';
	return null;
}
