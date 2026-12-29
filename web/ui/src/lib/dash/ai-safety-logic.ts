// Pure helpers of the "AI safety" panel. No imports on purpose: node --test loads this file directly.

export type KillSwitchView = {
	on: boolean;
	reason: string;
	by: string;
	at_ms: number;
	can_trip: boolean;
	can_reset: boolean;
	block_marker: boolean;
	approvals_enabled: boolean;
	real_account: boolean;
};

export type PreAuthRule = {
	id: string;
	script: string;
	hash: string;
	account: string;
	carrier?: string;
	symbols: string[];
	max_cost: number;
	daily_max_notional: number;
	daily_max_count: number;
	reduce_only: boolean;
	valid_from_ms: number;
	valid_until_ms: number;
	created_by: string;
	proposed_by?: string;
	created_at_ms: number;
	status: string;
	used_notional_today: number;
	used_count_today: number;
};

export const MAX_VALID_HOURS = 168;

/** Share of a limit already used, clamped to 0..1. A missing or zero limit reads as unused. */
export function usageRatio(used: number, max: number): number {
	if (!Number.isFinite(used) || !Number.isFinite(max) || max <= 0 || used <= 0) return 0;
	return Math.min(1, used / max);
}

export function usageNearLimit(used: number, max: number): boolean {
	return usageRatio(used, max) >= 0.9;
}

export type DurationUnit = 'd' | 'h' | 'm' | 's';

/** The two most significant non-zero units of a remaining time, e.g. [['d', 2], ['h', 3]]. Empty when over. */
export function durationParts(ms: number): [DurationUnit, number][] {
	if (!Number.isFinite(ms) || ms <= 0) return [];
	const total = Math.ceil(ms / 1000);
	const units: [DurationUnit, number][] = [
		['d', Math.floor(total / 86400)],
		['h', Math.floor((total % 86400) / 3600)],
		['m', Math.floor((total % 3600) / 60)],
		['s', total % 60]
	];
	const first = units.findIndex(([, value]) => value > 0);
	if (first < 0) return [];
	return units.slice(first, first + 2).filter(([, value]) => value > 0);
}

export function remainingMs(untilMs: number, nowMs: number): number {
	return Math.max(0, (untilMs || 0) - nowMs);
}

export function isSelf(user: string, applicant: string | undefined): boolean {
	return !!user && !!applicant && user === applicant;
}

// ---- error mapping -------------------------------------------------------------------------

export type KillErrorKey =
	'password' | 'blocked' | 'forbidden' | 'missing' | 'busy' | 'network' | 'other';

/** Kill switch POST: 400 missing password or unknown action, 401 wrong password, 403 role, 409 block marker. */
export function killErrorKey(code: number): KillErrorKey {
	switch (code) {
		case 400:
			return 'missing';
		case 401:
			return 'password';
		case 403:
			return 'forbidden';
		case 409:
			return 'blocked';
		case 429:
			return 'busy';
		case 0:
		case 502:
		case 503:
		case 504:
			return 'network';
		default:
			return 'other';
	}
}

export type DecisionErrorKey =
	| 'kill_switch'
	| 'principal_paused'
	| 'daily_limit'
	| 'preview_changed'
	| 'rule'
	| 'busy'
	| 'unavailable';

/**
 * Failure of an order approval decision. The body text carries the machine reason:
 * 423 kill_switch | principal_paused:<id>, 429 daily_limit, 409 preview_changed | rule_<code>.
 * Plain 401/403/409 without a known reason keep the page's generic notices, so they return undefined.
 */
export function decisionErrorKey(code: number, msg?: string): DecisionErrorKey | undefined {
	const text = msg ?? '';
	if (code === 423) return text.includes('principal_paused') ? 'principal_paused' : 'kill_switch';
	if (code === 429) return text.includes('daily_limit') ? 'daily_limit' : 'busy';
	if (code === 409) {
		if (text.includes('preview_changed')) return 'preview_changed';
		if (/rule_[a-z_]+/.test(text)) return 'rule';
	}
	if (code === 503) return 'unavailable';
	return undefined;
}

/** Failure reason stored on an approval record: kill_switch | rule_<code> | preview_changed | ... */
export type ReasonKey = 'kill_switch' | 'preview_changed' | 'rule' | undefined;
export function reasonKey(reason: string | undefined): ReasonKey {
	if (!reason) return undefined;
	if (reason === 'kill_switch') return 'kill_switch';
	if (reason === 'preview_changed') return 'preview_changed';
	if (reason.startsWith('rule_')) return 'rule';
	return undefined;
}

/** The rule code of "rule_order_limit" -> "order_limit"; undefined for other strings. */
export function ruleCode(text: string | undefined): string | undefined {
	const hit = /rule_([a-z_]+)/.exec(text ?? '');
	return hit ? hit[1] : undefined;
}

export const KNOWN_RULE_CODES = [
	'not_active',
	'reduce_only',
	'pair_not_allowed',
	'symbol_not_allowed',
	'strategy_not_allowed',
	'order_limit',
	'cumulative_limit',
	'daily_limit',
	'param_not_allowed',
	'no_rule'
] as const;

export type ScriptDecisionKey =
	'password' | 'forbidden' | 'gone' | 'changed' | 'busy' | 'network' | 'other';
export function scriptDecisionKey(code: number): ScriptDecisionKey {
	switch (code) {
		case 401:
			return 'password';
		case 403:
			return 'forbidden';
		case 404:
			return 'gone';
		case 409:
		case 423:
			return 'changed';
		case 429:
			return 'busy';
		case 0:
		case 502:
		case 503:
		case 504:
			return 'network';
		default:
			return 'other';
	}
}

export type RuleCreateErrorKey =
	'password' | 'forbidden' | 'script_changed' | 'dry_run' | 'unavailable' | 'invalid' | 'other';
export function ruleCreateErrorKey(code: number, msg?: string): RuleCreateErrorKey {
	switch (code) {
		case 401:
			return 'password';
		case 403:
			return 'forbidden';
		case 409:
			return 'dry_run';
		case 503:
			return 'unavailable';
		case 400:
			return (msg ?? '').includes('program hash') ? 'script_changed' : 'invalid';
		default:
			return 'other';
	}
}

// ---- pre-authorization form ----------------------------------------------------------------

export type RuleForm = {
	script: string;
	hash: string;
	symbols: string;
	maxCost: number | null;
	dailyNotional: number | null;
	dailyCount: number | null;
	reduceOnly: boolean;
	validHours: number;
};

export function parseSymbols(text: string): string[] {
	const out: string[] = [];
	for (const part of text.split(/[\s,;，；、]+/)) {
		const symbol = part.trim().toUpperCase();
		if (symbol && !out.includes(symbol)) out.push(symbol);
	}
	return out;
}

export type RuleFormError =
	| 'script'
	| 'symbols'
	| 'max_cost'
	| 'daily_notional'
	| 'daily_count'
	| 'daily_below_order'
	| 'valid_hours';

const positive = (value: number | null) =>
	typeof value === 'number' && Number.isFinite(value) && value > 0;

/** Mirrors the server rules so the button stays disabled until the form can succeed. */
export function validateRuleForm(form: RuleForm): RuleFormError[] {
	const errors: RuleFormError[] = [];
	if (!form.script || !form.hash) errors.push('script');
	if (!parseSymbols(form.symbols).length) errors.push('symbols');
	if (!form.reduceOnly) {
		if (!positive(form.maxCost)) errors.push('max_cost');
		if (!positive(form.dailyNotional)) errors.push('daily_notional');
		if (!positive(form.dailyCount) || !Number.isInteger(form.dailyCount))
			errors.push('daily_count');
		if (
			positive(form.maxCost) &&
			positive(form.dailyNotional) &&
			form.dailyNotional! < form.maxCost!
		) {
			errors.push('daily_below_order');
		}
	}
	if (!(form.validHours > 0 && form.validHours <= MAX_VALID_HOURS)) errors.push('valid_hours');
	return errors;
}

export function buildRuleBody(form: RuleForm, password: string) {
	return {
		script: form.script,
		hash: form.hash,
		symbols: parseSymbols(form.symbols),
		max_cost: form.maxCost ?? 0,
		daily_max_notional: form.dailyNotional ?? 0,
		daily_max_count: form.dailyCount ?? 0,
		reduce_only: form.reduceOnly,
		valid_hours: form.validHours,
		password
	};
}

export type Restatement = {
	script: string;
	symbols: string;
	maxCost: number;
	dailyNotional: number;
	dailyCount: number;
	reduceOnly: boolean;
	/** whole days when the validity is a multiple of 24h, otherwise hours */
	validUnit: 'day' | 'hour';
	validValue: number;
	/** The strategy whose orders the rule covers; empty means any strategy. */
	carrier: string;
};

/**
 * Text written by a script or an AI client, safe to show: control and invisible formatting characters
 * (bidirectional overrides among them) are spelled out, so they cannot reorder or hide what is read.
 */
export function visibleText(text: string): string {
	return text.replace(
		/(?![\n\t])[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu,
		(c) => `\\u{${c.codePointAt(0)!.toString(16)}}`
	);
}

/** Values for the plain-language summary shown under the form; undefined while the form is invalid. */
export function restatement(form: RuleForm): Restatement | undefined {
	if (validateRuleForm(form).length) return undefined;
	const wholeDays = form.validHours % 24 === 0;
	return {
		script: form.script,
		symbols: parseSymbols(form.symbols).join(', '),
		maxCost: form.maxCost ?? 0,
		dailyNotional: form.dailyNotional ?? 0,
		dailyCount: form.dailyCount ?? 0,
		reduceOnly: form.reduceOnly,
		// the form writes no carrier, so its rule covers any strategy
		carrier: '',
		validUnit: wholeDays ? 'day' : 'hour',
		validValue: wholeDays ? form.validHours / 24 : form.validHours
	};
}

/** Same summary for a stored rule (a proposal or an existing authorization). */
export function ruleRestatement(
	rule: Pick<
		PreAuthRule,
		| 'script'
		| 'symbols'
		| 'max_cost'
		| 'daily_max_notional'
		| 'daily_max_count'
		| 'reduce_only'
		| 'carrier'
	>,
	validHours: number
): Restatement {
	const wholeDays = validHours > 0 && validHours % 24 === 0;
	return {
		script: rule.script,
		symbols: (rule.symbols ?? []).join(', '),
		maxCost: rule.max_cost,
		dailyNotional: rule.daily_max_notional,
		dailyCount: rule.daily_max_count,
		reduceOnly: rule.reduce_only,
		carrier: rule.carrier ?? '',
		validUnit: wholeDays ? 'day' : 'hour',
		validValue: wholeDays ? validHours / 24 : validHours
	};
}

export function ruleStatus(
	rule: Pick<PreAuthRule, 'status' | 'valid_until_ms'>,
	nowMs: number
): 'active' | 'revoked' | 'expired' {
	if (rule.status === 'revoked') return 'revoked';
	if (rule.status === 'expired' || (rule.status === 'active' && rule.valid_until_ms <= nowMs))
		return 'expired';
	return 'active';
}

// ---- to-do merge ---------------------------------------------------------------------------

export type OrderApprovalLite = {
	id: string;
	action: string;
	account: string;
	applicant: string;
	status: string;
	expires_at_ms: number;
	preview?: { notional?: Record<string, number> };
};
export type ScriptProposalLite = {
	id: string;
	kind: string;
	status: string;
	script: string;
	hash?: string;
	applicant: string;
	expires_at_ms: number;
};

export type Todo =
	| {
			source: 'order';
			id: string;
			sortMs: number;
			needsVerify: boolean;
			applicant: string;
			expiresMs: number;
			self: boolean;
			expired: boolean;
			item: OrderApprovalLite;
	  }
	| {
			source: 'script';
			id: string;
			sortMs: number;
			needsVerify: false;
			applicant: string;
			expiresMs: number;
			self: boolean;
			expired: boolean;
			item: ScriptProposalLite;
	  };

/**
 * One list for both kinds of approvals. Orders that need a manual check ("unknown") stay in the list without a
 * deadline. Pending items come first, soonest deadline first; expired ones sink to the end.
 */
export function mergeTodos(
	orders: OrderApprovalLite[],
	scripts: ScriptProposalLite[],
	user: string,
	nowMs: number
): Todo[] {
	const out: Todo[] = [];
	for (const item of orders) {
		if (item.status !== 'pending' && item.status !== 'unknown') continue;
		const needsVerify = item.status === 'unknown';
		out.push({
			source: 'order',
			id: item.id,
			item,
			needsVerify,
			applicant: item.applicant,
			expiresMs: item.expires_at_ms,
			self: isSelf(user, item.applicant),
			expired: !needsVerify && item.expires_at_ms <= nowMs,
			sortMs: needsVerify ? -1 : item.expires_at_ms
		});
	}
	for (const item of scripts) {
		if (item.status !== 'pending') continue;
		out.push({
			source: 'script',
			id: item.id,
			item,
			needsVerify: false,
			applicant: item.applicant,
			expiresMs: item.expires_at_ms,
			self: isSelf(user, item.applicant),
			expired: item.expires_at_ms <= nowMs,
			sortMs: item.expires_at_ms
		});
	}
	return out.sort((a, b) => Number(a.expired) - Number(b.expired) || a.sortMs - b.sortMs);
}

/** Which of the two states the "AI trading on real account" strip shows. */
export type RealAccountState = 'paper' | 'off' | 'on';
export function realAccountState(
	view: Pick<KillSwitchView, 'real_account' | 'approvals_enabled'> | undefined
): RealAccountState | undefined {
	if (!view) return undefined;
	if (!view.real_account) return 'paper';
	return view.approvals_enabled ? 'on' : 'off';
}

// ---- failure reasons by machine code -----------------------------------------------------------

/** Stable reason codes of an order approval (GET /approvals reason_code). "other" and unknown codes show the raw text. */
export const REASON_CODES = [
	'kill_switch',
	'principal_paused',
	'daily_limit',
	'rule_order_limit',
	'rule_cumulative_limit',
	'rule_reduce_only',
	'rule_not_active',
	'rule_symbol',
	'rule_strategy',
	'rule_param',
	'rule_missing',
	'preview_changed',
	'approval_expired',
	'authorization_changed',
	'targets_unconfirmed',
	'execution_unconfirmed',
	'dispatch_interrupted',
	'remote_command_limit',
	'entry_rejected'
] as const;
export type ReasonCode = (typeof REASON_CODES)[number];

const LEGACY_RULE_CODES: Record<string, ReasonCode> = {
	not_active: 'rule_not_active',
	reduce_only: 'rule_reduce_only',
	pair_not_allowed: 'rule_symbol',
	symbol_not_allowed: 'rule_symbol',
	strategy_not_allowed: 'rule_strategy',
	order_limit: 'rule_order_limit',
	cumulative_limit: 'rule_cumulative_limit',
	daily_limit: 'daily_limit',
	param_not_allowed: 'rule_param',
	no_rule: 'rule_missing'
};

export type FailureReason = { key?: ReasonCode; raw: string };

/**
 * The reason of a failed approval: the machine code first, then the legacy text (older servers send only
 * "rule_order_limit" style strings). Anything else keeps the raw backend text so nothing is hidden.
 */
export function failureReason(code: string | undefined, raw: string | undefined): FailureReason {
	const text = raw ?? '';
	if (code && (REASON_CODES as readonly string[]).includes(code))
		return { key: code as ReasonCode, raw: text };
	if (!code || code === 'other') {
		if ((REASON_CODES as readonly string[]).includes(text))
			return { key: text as ReasonCode, raw: text };
		if (text.startsWith('principal_paused')) return { key: 'principal_paused', raw: text };
		const legacy = ruleCode(text);
		if (legacy && LEGACY_RULE_CODES[legacy]) return { key: LEGACY_RULE_CODES[legacy], raw: text };
	}
	return { raw: text };
}

// ---- approval rules and usage ---------------------------------------------------------------------

export type Amounts = Record<string, number>;
export type RuleStatus = 'active' | 'not_started' | 'expired';
export type ApprovalRule = {
	id: string;
	index: number;
	principal: string;
	account: string;
	actions: string[];
	pairs: string[];
	strategies: string[];
	max_order: Amounts | null;
	max_cumulative: Amounts | null;
	max_calls: number;
	max_in_flight: number;
	daily_max_notional: Amounts | null;
	daily_max_calls: number | null;
	valid_from_ms: number | null;
	valid_until_ms: number | null;
	reduce_only: boolean;
	allow_symbols: string[] | null;
	allow_params: Record<string, { min: number; max: number }> | null;
	status: string;
	used_today: { notional: Amounts; calls: number };
	used_window: { notional: Amounts; calls: number };
};
export type ApprovalRulesView = {
	account: string;
	real_account: boolean;
	approvals_enabled: boolean;
	kill_switch: boolean;
	slippage_buffer: number;
	ttl_seconds: number;
	window_seconds: number;
	rules: ApprovalRule[];
};

export type LimitUse = {
	/** empty for a count */
	currency: string;
	used: number;
	limit: number;
	remaining: number;
	ratio: number;
	near: boolean;
	over: boolean;
};

/** One value against one limit. Remaining never goes below zero; a missing or non-positive limit yields undefined. */
export function limitUse(
	used: number | undefined,
	limit: number | null | undefined,
	currency = ''
): LimitUse | undefined {
	if (typeof limit !== 'number' || !Number.isFinite(limit) || limit <= 0) return undefined;
	const value = typeof used === 'number' && Number.isFinite(used) && used > 0 ? used : 0;
	return {
		currency,
		used: value,
		limit,
		remaining: Math.max(0, limit - value),
		ratio: usageRatio(value, limit),
		near: usageNearLimit(value, limit),
		over: value >= limit
	};
}

/** Amount limits per currency, sorted by currency. Currencies that only appear in `used` have no limit and are left out. */
export function amountUses(
	limits: Amounts | null | undefined,
	used: Amounts | null | undefined
): LimitUse[] {
	const out: LimitUse[] = [];
	for (const currency of Object.keys(limits ?? {}).sort()) {
		const row = limitUse(used?.[currency], limits?.[currency], currency);
		if (row) out.push(row);
	}
	return out;
}

/** Status of a rule at `nowMs`: the time window decides when it is known, otherwise the server's status. */
export function approvalRuleStatus(
	rule: Pick<ApprovalRule, 'status' | 'valid_from_ms' | 'valid_until_ms'>,
	nowMs: number
): RuleStatus {
	const from = rule.valid_from_ms,
		until = rule.valid_until_ms;
	if (typeof until === 'number' && until > 0 && nowMs >= until) return 'expired';
	if (typeof from === 'number' && from > 0 && nowMs < from) return 'not_started';
	if (rule.status === 'expired') return 'expired';
	if (rule.status === 'not_started' && from == null) return 'not_started';
	return 'active';
}

export type RuleValidity =
	| { kind: 'open' }
	| { kind: 'ends'; ms: number }
	| { kind: 'starts'; ms: number }
	| { kind: 'ended' };

/** What to say about the time of a rule: no end date, time left, time until it starts, or already over. */
export function ruleValidity(
	rule: Pick<ApprovalRule, 'status' | 'valid_from_ms' | 'valid_until_ms'>,
	nowMs: number
): RuleValidity {
	const status = approvalRuleStatus(rule, nowMs);
	if (status === 'expired') return { kind: 'ended' };
	if (status === 'not_started')
		return { kind: 'starts', ms: remainingMs(rule.valid_from_ms ?? 0, nowMs) };
	if (typeof rule.valid_until_ms === 'number' && rule.valid_until_ms > 0)
		return { kind: 'ends', ms: remainingMs(rule.valid_until_ms, nowMs) };
	return { kind: 'open' };
}

export type ApprovalDailyUsage = {
	amounts: LimitUse[];
	calls: LimitUse | undefined;
};

/** "Used today / limit" of an approval detail. Empty when the matched rule has no daily limit. */
export function approvalDailyUsage(
	used: { notional?: Amounts; calls?: number } | null | undefined,
	limit: { notional?: Amounts | null; calls?: number | null } | null | undefined
): ApprovalDailyUsage {
	if (!limit) return { amounts: [], calls: undefined };
	return {
		amounts: amountUses(limit.notional, used?.notional),
		calls: limitUse(used?.calls, limit.calls)
	};
}

/** An amounts map from the wire: numeric entries only; anything else (null, a bare number, junk) reads as no limit. */
export function asAmounts(value: unknown): Amounts | null {
	if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
	const out: Amounts = {};
	for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
		if (typeof entry === 'number' && Number.isFinite(entry)) out[key] = entry;
	}
	return Object.keys(out).length ? out : null;
}

const strings = (value: unknown): string[] =>
	Array.isArray(value) ? value.filter((v): v is string => typeof v === 'string') : [];
const num = (value: unknown): number | null =>
	typeof value === 'number' && Number.isFinite(value) ? value : null;
type RawObject = Record<string, unknown> | null | undefined;
const usage = (value: RawObject) => ({
	notional: asAmounts(value?.notional) ?? {},
	calls: num(value?.calls) ?? 0
});

/** One rule of GET /approval_rules with every field coerced to the type the page relies on. */
export function readApprovalRule(raw: RawObject): ApprovalRule {
	return {
		id: String(raw?.id ?? ''),
		index: num(raw?.index) ?? 0,
		principal: String(raw?.principal ?? ''),
		account: String(raw?.account ?? ''),
		actions: strings(raw?.actions),
		pairs: strings(raw?.pairs),
		strategies: strings(raw?.strategies),
		max_order: asAmounts(raw?.max_order),
		max_cumulative: asAmounts(raw?.max_cumulative),
		max_calls: num(raw?.max_calls) ?? 0,
		max_in_flight: num(raw?.max_in_flight) ?? 0,
		daily_max_notional: asAmounts(raw?.daily_max_notional),
		daily_max_calls: num(raw?.daily_max_calls),
		valid_from_ms: num(raw?.valid_from_ms),
		valid_until_ms: num(raw?.valid_until_ms),
		reduce_only: raw?.reduce_only === true,
		allow_symbols: Array.isArray(raw?.allow_symbols) ? strings(raw.allow_symbols) : null,
		allow_params:
			raw?.allow_params && typeof raw.allow_params === 'object'
				? (raw.allow_params as Record<string, { min: number; max: number }>)
				: null,
		status: String(raw?.status ?? ''),
		used_today: usage(raw?.used_today as RawObject),
		used_window: usage(raw?.used_window as RawObject)
	};
}
