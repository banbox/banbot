// Minimal REST contract of the script management page. The handlers live in the
// backend script host (research: /api/dev/script/*, live read-only: /api/bot/script/*).
import { getAccApi, getApi, postApi, type ApiResult } from '$lib/netio';

export type Capability = 'data.read' | 'query' | 'notify' | 'trade' | 'ui' | 'kv' | 'net';
export type ScriptVersion = {
	name: string;
	version: number;
	hash: string;
	slot: string;
	capabilities?: Capability[];
	meta?: { doc?: string; params?: Record<string, unknown> };
	source?: string;
	note?: string;
	created_ms: number;
};
export type ScriptActive = { version: number; hash: string; activated_ms: number };
/** One recorded run (GET .../script/runs). Optional: older servers do not serve it. */
export type RunRecord = {
	id: number;
	time_ms: number;
	name: string;
	version?: number;
	hash?: string;
	slot?: string;
	origin?: string;
	ok: boolean;
	error_kind?: string;
	error?: string;
	duration_ms?: number;
	output?: string;
	logs?: string[];
	notices?: number;
	intents?: number;
};
export type ScriptRow = ScriptVersion & {
	active?: ScriptActive | null;
	/** Optional, filled by the page from the run log, or by the server when it knows. */
	last_run?: RunRecord | null;
	auto_rolled_back?: boolean;
	auto_rolled_back_at_ms?: number;
	auto_rolled_back_from?: number;
};
export type HistoryVersion = ScriptVersion & { author?: string; active?: boolean };
export type ConfirmDecision = {
	required: boolean;
	reasons?: string[];
	reason_codes?: string[];
	blocked?: boolean;
	blocked_why?: string;
	blocked_code?: string;
	preview_hints?: string[];
	hint_codes?: string[];
};
export type RunOutput = {
	output?: unknown;
	logs?: { level: string; text: string }[];
	notices?: { level: string; message: string }[];
	intents?: { action: string; symbol?: string; side?: string }[];
	ui?: { op: string }[];
	duration_ns?: number;
	hash?: string;
	dry_run?: boolean;
};
export type ScriptErr = { kind: string; message: string; line?: number; hint?: string };
export type ScriptAction = 'activate' | 'rollback' | 'disable';

export function scriptApi(live: boolean) {
	const read = (path: string, query?: Record<string, string | number>) =>
		live ? getAccApi('/script' + path, query) : getApi('/dev/script' + path, query);
	return {
		list: () => read('/list'),
		history: (name: string) => read('/history', { name }),
		get: (name: string, version: number) => read('/get', { name, version }),
		// newest first; `before` is the id cursor of the previous page. limit: default 50, at most 200.
		runs: (name?: string, limit = 100, before?: number): Promise<ApiResult> =>
			read('/runs', { ...(name ? { name } : {}), limit, ...(before ? { before } : {}) }),
		// live only: pending activate/rollback proposals of scripts that can trade
		approvals: (cursor?: string): Promise<ApiResult> =>
			getAccApi('/script_approvals', cursor ? { cursor } : undefined),
		// research only
		run: (body: Record<string, unknown>): Promise<ApiResult> => postApi('/dev/script/run', body),
		preview: (action: ScriptAction, name: string, version: number): Promise<ApiResult> =>
			postApi('/dev/script/confirm_preview', { kind: action, name, version }),
		apply: (
			action: ScriptAction,
			name: string,
			version: number,
			confirmed: boolean
		): Promise<ApiResult> => postApi('/dev/script/' + action, { name, version, confirmed })
	};
}

export const ALL_CAPS: Capability[] = ['data.read', 'query', 'notify', 'trade', 'ui', 'kv', 'net'];
/** Capabilities that can move money or leave the machine and must be reviewed before activation. */
export const SENSITIVE_CAPS: ReadonlySet<Capability> = new Set(['trade', 'net']);
