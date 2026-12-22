// Plain-language presentation helpers of the script page. Pure functions: they
// return keys, not translated text, so the page maps them to messages and the
// logic stays testable without the i18n runtime.

export const SLOT_KEYS = [
	'research',
	'ui',
	'filter',
	'signal',
	'strategy',
	'entry_filter',
	'portfolio'
] as const;
export type SlotKey = (typeof SLOT_KEYS)[number];

/** The slot key of a script, or 'other' for a slot this page does not know yet. */
export function slotKey(slot?: string): SlotKey | 'other' {
	return (SLOT_KEYS as readonly string[]).includes(slot ?? '') ? (slot as SlotKey) : 'other';
}

// Capabilities, sensitive ones first so they are never hidden behind a "+N".
const CAP_ORDER = ['trade', 'net', 'notify', 'data.read', 'query', 'ui', 'kv'];
const WARN_CAPS = new Set(['trade', 'net']);
export type CapTag = { cap: string; warn: boolean };

export function capTags(caps?: readonly string[] | null): CapTag[] {
	const unique = [...new Set(caps ?? [])];
	const rank = (cap: string) => {
		const i = CAP_ORDER.indexOf(cap);
		return i < 0 ? CAP_ORDER.length : i;
	};
	return unique
		.sort((a, b) => rank(a) - rank(b) || a.localeCompare(b))
		.map((cap) => ({ cap, warn: WARN_CAPS.has(cap) }));
}

export const canTrade = (caps?: readonly string[] | null) => !!caps?.includes('trade');

export type RunLite = {
	time_ms?: number;
	ok?: boolean;
	error?: string;
	error_kind?: string;
	output?: string;
	duration_ms?: number;
	origin?: string;
	id?: number;
	version?: number;
	intents?: number;
	notices?: number;
	logs?: string[];
};

export type RowLite = {
	name: string;
	version: number;
	active?: { version: number } | null;
	auto_rolled_back?: boolean;
	auto_rolled_back_at_ms?: number;
	auto_rolled_back_from?: number;
	last_run?: RunLite | null;
};

export type ScriptState = 'error' | 'rolled_back' | 'active' | 'inactive';

/** The one state dot of a list row. A failing last run wins, then a self-rollback, then on/off. */
export function scriptState(row: RowLite): ScriptState {
	// A failed trial of a version that is not the running one says nothing about the script.
	const last = row.last_run;
	const other = !!row.active && !!last?.version && last.version !== row.active.version;
	if (last && last.ok === false && !other) return 'error';
	if (row.auto_rolled_back) return 'rolled_back';
	return row.active ? 'active' : 'inactive';
}

export type RollbackNote = { kind: 'to' | 'off'; from?: number; to?: number; atMs?: number };

/**
 * What the self-rollback of a script did, for the line under its status: which version kept failing, which one
 * runs now (or that the script is off), and when. Undefined when the script was not rolled back automatically.
 */
export function rollbackNote(row: RowLite): RollbackNote | undefined {
	if (!row.auto_rolled_back) return undefined;
	const from =
		row.auto_rolled_back_from && row.auto_rolled_back_from > 0
			? row.auto_rolled_back_from
			: undefined;
	const atMs =
		row.auto_rolled_back_at_ms && row.auto_rolled_back_at_ms > 0
			? row.auto_rolled_back_at_ms
			: undefined;
	return row.active
		? { kind: 'to', from, to: row.active.version, atMs }
		: { kind: 'off', from, atMs };
}

/** A newer saved version than the one running: shown as a hint, not a state. */
export const hasNewerVersion = (row: RowLite) => !!row.active && row.version > row.active.version;

/** Versions oldest first. The backend sends newest first; the page must not guess. */
export function sortVersions<T extends { version: number }>(versions: readonly T[]): T[] {
	return [...versions].sort((a, b) => a.version - b.version);
}

/** Latest run of each script from a newest-first (or any order) run list. */
export function latestRuns<T extends RunLite & { name?: string }>(
	runs: readonly T[]
): Map<string, T> {
	const out = new Map<string, T>();
	for (const run of runs) {
		if (!run.name) continue;
		const prev = out.get(run.name);
		if (!prev || (run.time_ms ?? 0) > (prev.time_ms ?? 0)) out.set(run.name, run);
	}
	return out;
}

/** One-line result of a run: the error when it failed, else a compact output preview. */
export function runBrief(run: RunLite | null | undefined, max = 72): string {
	if (!run) return '';
	const raw =
		run.ok === false ? [run.error_kind, run.error].filter(Boolean).join(': ') : (run.output ?? '');
	const text = raw.replace(/\s+/g, ' ').trim();
	return text.length > max ? text.slice(0, max - 1) + '…' : text;
}

export type RelativeTime = { value: number; unit: 'second' | 'minute' | 'hour' | 'day' };

/**
 * Largest whole unit of an elapsed time, for Intl.RelativeTimeFormat. Negative = in the past. A timestamp after
 * `now` (a run newer than the page's last clock tick) reads as now, not as a time to come.
 */
export function relativeTime(ms: number, now: number): RelativeTime {
	const diff = Math.min(0, Math.round((ms - now) / 1000));
	const abs = Math.abs(diff);
	if (abs < 60) return { value: diff, unit: 'second' };
	if (abs < 3600) return { value: Math.round(diff / 60), unit: 'minute' };
	if (abs < 86400) return { value: Math.round(diff / 3600), unit: 'hour' };
	return { value: Math.round(diff / 86400), unit: 'day' };
}

// --- Confirmation preview -------------------------------------------------

export type ConfirmLike = {
	required?: boolean;
	reasons?: string[];
	/** Parallel to `reasons`: stable codes. Older servers omit them and the page falls back to the text. */
	reason_codes?: string[];
	blocked?: boolean;
	blocked_why?: string;
	blocked_code?: string;
	preview_hints?: string[];
	hint_codes?: string[];
};

export type ReasonKey =
	| 'strategy'
	| 'trade'
	| 'filter'
	| 'replace'
	| 'net'
	| 'preauth_covered'
	| 'paper_trade'
	| 'unknown_op';

const REASON_BY_CODE: Record<string, ReasonKey> = {
	unknown_operation: 'unknown_op',
	run_effects_trade: 'trade',
	strategy_affects_orders: 'strategy',
	has_trade_capability: 'trade',
	filter_changes_live_symbols: 'filter',
	replaces_active: 'replace',
	has_net_capability: 'net',
	live_trade_preauthorized: 'preauth_covered',
	dry_run_trade_needs_confirm: 'paper_trade'
};

const HINT_BY_CODE: Record<string, HintKey> = {
	script_hash: 'hash',
	capability_list: 'caps',
	triggers: 'trigger',
	symbols_timeframes: 'symbols',
	signal_notify_audit: 'audit',
	preauth_rule: 'preauth',
	account: 'account',
	carrier_max_cost: 'limits',
	preauth_rule_id: 'rule_id',
	show_diff: 'diff'
};

export const reasonKeyOfCode = (code?: string): ReasonKey | undefined =>
	code ? REASON_BY_CODE[code] : undefined;
export const hintKeyOfCode = (code?: string): HintKey | undefined =>
	code ? HINT_BY_CODE[code] : undefined;

/** Maps a backend reason (human text from the policy) to a translatable key. Fallback for servers without codes. */
export function reasonKey(text: string): ReasonKey | undefined {
	if (/已有预授权/.test(text) || /pre-?authori[sz]ation rule exists/i.test(text))
		return 'preauth_covered';
	if (/strategy 槽/.test(text)) return 'strategy';
	if (/filter 会改变/.test(text)) return 'filter';
	if (/替换正在生效/.test(text)) return 'replace';
	if (/net 能力/.test(text)) return 'net';
	if (/dry_run\/paper/.test(text)) return 'paper_trade';
	if (/trade 能力|交易意图/.test(text)) return 'trade';
	if (/未知操作/.test(text)) return 'unknown_op';
	return undefined;
}

export type HintKey =
	| 'hash'
	| 'caps'
	| 'trigger'
	| 'symbols'
	| 'audit'
	| 'preauth'
	| 'account'
	| 'limits'
	| 'rule_id'
	| 'diff';

const HINTS: [RegExp, HintKey][] = [
	[/脚本哈希/, 'hash'],
	[/能力清单/, 'caps'],
	[/触发器/, 'trigger'],
	[/品种\/周期/, 'symbols'],
	[/通知用户并写审计/, 'audit'],
	[/预授权规则 ?id/, 'rule_id'],
	[/^预授权规则/, 'preauth'],
	[/^账户$/, 'account'],
	[/carrier|max_cost/, 'limits'],
	[/diff/, 'diff']
];
export function hintKey(text: string): HintKey | undefined {
	return HINTS.find(([re]) => re.test(text))?.[1];
}

export type Item = { key?: string; raw: string };

export type Explained = {
	state: 'free' | 'confirm' | 'blocked';
	reasons: Item[];
	hints: Item[];
	/** Where a blocked operation continues: a live-account trade needs a pre-authorization rule. */
	next?: 'preauth';
	blockedRaw?: string;
};

/** The confirm_preview answer as the page shows it. */
export function explainDecision(d: ConfirmLike | null | undefined): Explained {
	const decision = d ?? {};
	const reasons = (decision.reasons ?? []).map((raw, i) => ({
		key: reasonKeyOfCode(decision.reason_codes?.[i]) ?? reasonKey(raw),
		raw
	}));
	const hints = (decision.preview_hints ?? []).map((raw, i) => ({
		key: hintKeyOfCode(decision.hint_codes?.[i]) ?? hintKey(raw),
		raw
	}));
	if (decision.blocked) {
		const why = decision.blocked_why ?? '';
		const preauth = decision.blocked_code
			? decision.blocked_code === 'live_trade_blocked'
			: /预授权|pre-?auth/i.test(why);
		return {
			state: 'blocked',
			reasons,
			hints,
			blockedRaw: why,
			next: preauth ? 'preauth' : undefined
		};
	}
	return { state: decision.required ? 'confirm' : 'free', reasons, hints };
}

// --- Errors ---------------------------------------------------------------

export const ERROR_KINDS = [
	'syntax',
	'meta',
	'capability',
	'timeout',
	'runtime',
	'output',
	'data_missing',
	'limit',
	'params',
	'request'
] as const;
export type ErrorKind = (typeof ERROR_KINDS)[number];
export type ScriptErrLike = { kind?: string; message?: string; line?: number; hint?: string };

/** A ScriptError as "what happened / where / how to fix". */
export function errorView(err: ScriptErrLike) {
	const kind = (ERROR_KINDS as readonly string[]).includes(err.kind ?? '')
		? (err.kind as ErrorKind)
		: undefined;
	return {
		kind,
		message: (err.message ?? '').trim(),
		line: err.line && err.line > 0 ? err.line : undefined,
		hint: (err.hint ?? '').trim() || undefined
	};
}

export type FailureKey =
	'denied' | 'missing' | 'unavailable' | 'conflict' | 'busy' | 'bad_request' | 'generic';

/** HTTP status of a script request to the sentence the user sees. */
export function failureKey(code: number): FailureKey {
	if (code === 401 || code === 403) return 'denied';
	if (code === 404) return 'missing';
	if (code === 503) return 'unavailable';
	if (code === 409) return 'conflict';
	if (code === 429) return 'busy';
	if (code === 400) return 'bad_request';
	return 'generic';
}

// --- Live approvals -------------------------------------------------------

export type ScriptApproval = {
	id: string;
	kind: string;
	status: string;
	script?: string;
	version?: number;
	applicant?: string;
};

/** Pending activate/rollback proposals of one script (preauth rule proposals excluded). */
export function pendingFor(
	items: readonly ScriptApproval[] | undefined,
	name: string
): ScriptApproval[] {
	return (items ?? []).filter(
		(it) => it.status === 'pending' && it.script === name && it.kind !== 'preauth'
	);
}

// --- Empty state ----------------------------------------------------------

/** Example sentences a user can say to the assistant; shown as copyable chips. */
export const EXAMPLE_PROMPTS = ['rsi_alert', 'top_volume', 'weekly_filter'] as const;
