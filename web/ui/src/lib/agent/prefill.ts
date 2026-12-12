// Maps the fields of a prefillForm command onto page drafts. Strict on purpose:
// an unknown key, a wrong type or a value the page cannot offer rejects the
// whole command, so a half-filled form never passes for what the assistant meant.
// Only drafts are produced here; nothing is submitted.

export type PrefillOutcome<T> =
	| { ok: true; values: T; fields: string[] }
	| { ok: false; reason: 'invalid_fields'; detail: string };

const fail = (detail: string): { ok: false; reason: 'invalid_fields'; detail: string } => ({
	ok: false,
	reason: 'invalid_fields',
	detail
});
const isObject = (v: unknown): v is Record<string, unknown> =>
	!!v && typeof v === 'object' && !Array.isArray(v);
const text = (v: unknown, max = 200): v is string => typeof v === 'string' && v.length <= max;
const posInt = (v: unknown, min: number, max: number): v is number =>
	typeof v === 'number' && Number.isInteger(v) && v >= min && v <= max;
const finiteNum = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);

function unknownKeys(
	fields: Record<string, unknown>,
	allowed: readonly string[]
): string | undefined {
	const extra = Object.keys(fields).find((key) => !allowed.includes(key));
	return extra ? `unknown field ${extra.slice(0, 40)}` : undefined;
}

// --- Optimize -------------------------------------------------------------

export type OptimizeRow = { name: string; min: string; max: string; values: string };
export type OptimizeDraft = {
	strategy?: string;
	sampler?: string;
	picker?: string;
	rounds?: number;
	concurrency?: number;
	rolling?: boolean;
	review?: string;
	run?: string;
	config?: string;
	parameters?: OptimizeRow[];
};
export type OptimizeOptions = {
	strategies: readonly string[];
	samplers: readonly string[];
	pickers: readonly string[];
};
const OPT_KEYS = [
	'strategy',
	'sampler',
	'picker',
	'rounds',
	'concurrency',
	'rolling',
	'review_period',
	'run_period',
	'parameters',
	'config'
];
const PERIOD = /^[1-9][0-9]{0,2}[A-Za-z]{1,2}$/;
const MAX_PARAMS = 24;
const MAX_CONFIG = 20000;

function optimizeRows(value: unknown): OptimizeRow[] | string {
	const entries: [unknown, unknown][] = Array.isArray(value)
		? value.map((row) => [isObject(row) ? row.name : undefined, row])
		: isObject(value)
			? Object.entries(value)
			: [];
	if (!entries.length || entries.length > MAX_PARAMS) return 'parameters must hold 1 to 24 entries';
	const rows: OptimizeRow[] = [];
	for (const [name, spec] of entries) {
		if (
			!text(name, 64) ||
			!name.trim() ||
			rows.some((r) => r.name === name.trim()) ||
			!isObject(spec)
		)
			return 'invalid parameter entry';
		if (Array.isArray(spec.values)) {
			if (!spec.values.length || spec.values.length > 64 || !spec.values.every(finiteNum))
				return `invalid values for ${name}`;
			rows.push({ name: name.trim(), min: '', max: '', values: spec.values.join(',') });
		} else if (finiteNum(spec.min) && finiteNum(spec.max) && spec.min <= spec.max) {
			rows.push({ name: name.trim(), min: String(spec.min), max: String(spec.max), values: '' });
		} else return `invalid range for ${name}`;
	}
	return rows;
}

export function mapOptimizePrefill(
	fields: Record<string, unknown>,
	options: OptimizeOptions
): PrefillOutcome<OptimizeDraft> {
	const extra = unknownKeys(fields, OPT_KEYS);
	if (extra) return fail(extra);
	const values: OptimizeDraft = {};
	const has = (key: string) => fields[key] !== undefined;
	if (has('strategy')) {
		const v = fields.strategy;
		if (!text(v, 128) || (v !== '' && !options.strategies.includes(v)))
			return fail('unknown strategy');
		values.strategy = v;
	}
	if (has('sampler')) {
		if (!text(fields.sampler, 32) || !options.samplers.includes(fields.sampler))
			return fail('unknown sampler');
		values.sampler = fields.sampler;
	}
	if (has('picker')) {
		if (!text(fields.picker, 32) || !options.pickers.includes(fields.picker))
			return fail('unknown picker');
		values.picker = fields.picker;
	}
	if (has('rounds')) {
		if (!posInt(fields.rounds, 1, 500)) return fail('rounds must be an integer from 1 to 500');
		values.rounds = fields.rounds;
	}
	if (has('concurrency')) {
		if (!posInt(fields.concurrency, 1, 4))
			return fail('concurrency must be an integer from 1 to 4');
		values.concurrency = fields.concurrency;
	}
	if (has('rolling')) {
		if (typeof fields.rolling !== 'boolean') return fail('rolling must be a boolean');
		values.rolling = fields.rolling;
	}
	for (const [key, target] of [
		['review_period', 'review'],
		['run_period', 'run']
	] as const) {
		if (!has(key)) continue;
		const v = fields[key];
		if (!text(v, 8) || !PERIOD.test(v)) return fail(`${key} looks like 3y or 6M`);
		values[target] = v;
		values.rolling = true;
	}
	if (has('config')) {
		if (!text(fields.config, MAX_CONFIG))
			return fail('config must be a string up to 20000 characters');
		values.config = fields.config;
	}
	if (has('parameters')) {
		const rows = optimizeRows(fields.parameters);
		if (typeof rows === 'string') return fail(rows);
		values.parameters = rows;
	}
	return Object.keys(values).length
		? { ok: true, values, fields: Object.keys(fields) }
		: fail('no fields');
}

/** Bounded summary of the optimize form for the assistant. Never includes the YAML body. */
export function optimizeSummary(d: {
	strategy: string;
	sampler: string;
	picker: string;
	rounds: number;
	concurrency: number;
	rolling: boolean;
	review: string;
	run: string;
	parameters: { name: string; min: string; max: string; values: string }[];
	config: string;
}): string {
	const params = d.parameters
		.filter((p) => p.name.trim())
		.slice(0, 12)
		.map((p) => `${p.name.trim()}=${p.values ? `[${p.values}]` : `${p.min}..${p.max}`}`)
		.join(', ');
	return [
		`strategy=${d.strategy || 'all'}`,
		`sampler=${d.sampler}`,
		`picker=${d.picker}`,
		`rounds=${d.rounds}`,
		`concurrency=${d.concurrency}`,
		d.rolling ? `rolling=${d.review}/${d.run}` : 'rolling=off',
		`parameters=${d.parameters.length}${params ? ` (${params})` : ''}`,
		`config=${d.config.trim() ? d.config.length + ' chars' : 'none'}`
	].join('; ');
}

// --- Deploy ---------------------------------------------------------------

export type DeployDraft = {
	source?: 'strategy' | 'backtest' | 'trial';
	strategy?: string;
	taskId?: number;
	trial?: string;
	account?: string;
	port?: number;
};
export type DeployOptions = { strategies: readonly string[]; paperAccounts: readonly string[] };
const DEPLOY_KEYS = ['source', 'strategy', 'task_id', 'trial', 'account', 'port'];

/** Paper accounts only: live accounts are never offered here, so they can never be filled. */
export function mapDeployPrefill(
	fields: Record<string, unknown>,
	options: DeployOptions
): PrefillOutcome<DeployDraft> {
	const extra = unknownKeys(fields, DEPLOY_KEYS);
	if (extra) return fail(extra);
	const values: DeployDraft = {};
	if (fields.source !== undefined) {
		if (fields.source !== 'strategy' && fields.source !== 'backtest' && fields.source !== 'trial')
			return fail('source must be strategy, backtest or trial');
		values.source = fields.source;
	}
	if (fields.strategy !== undefined) {
		if (!text(fields.strategy, 128) || !options.strategies.includes(fields.strategy))
			return fail('unknown strategy');
		values.strategy = fields.strategy;
		values.source ??= 'strategy';
	}
	if (fields.task_id !== undefined) {
		if (!posInt(fields.task_id, 1, Number.MAX_SAFE_INTEGER))
			return fail('task_id must be a positive integer');
		values.taskId = fields.task_id;
	}
	if (fields.trial !== undefined) {
		if (!text(fields.trial, 64) || !/^[A-Za-z0-9_.:-]{1,64}$/.test(fields.trial))
			return fail('invalid trial id');
		values.trial = fields.trial;
	}
	if (fields.account !== undefined) {
		if (!text(fields.account, 64) || !options.paperAccounts.includes(fields.account))
			return fail('account must be a paper account of this workspace');
		values.account = fields.account;
	}
	if (fields.port !== undefined) {
		if (!posInt(fields.port, 1024, 65535)) return fail('port must be from 1024 to 65535');
		values.port = fields.port;
	}
	return Object.keys(values).length
		? { ok: true, values, fields: Object.keys(fields) }
		: fail('no fields');
}

/** Summary of the deploy form. Account names and ports stay out: they identify the machine, not the intent. */
export function deploySummary(d: {
	source: string;
	strategy: string;
	taskId?: number;
	trial: string;
	hasAccount: boolean;
}): string {
	return [
		`source=${d.source}`,
		d.source === 'strategy' ? `strategy=${d.strategy || 'none'}` : `task_id=${d.taskId ?? 'none'}`,
		d.source === 'trial' ? `trial=${d.trial || 'none'}` : '',
		`account=${d.hasAccount ? 'chosen' : 'none'}`
	]
		.filter(Boolean)
		.join('; ');
}

// --- Data download --------------------------------------------------------

export type DownloadDraft = {
	market?: string;
	symbols?: string[];
	periods?: string[];
	startTime?: string;
	endTime?: string;
};
/** markets: market labels of the runtime. */
export type DownloadOptions = { markets: readonly string[]; periods: readonly string[] };
const DL_KEYS = ['market', 'symbols', 'periods', 'start_time', 'end_time'];
const SYMBOL = /^[A-Za-z0-9._:/-]{1,40}$/;
const WALL = /^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?$/;

export function mapDownloadPrefill(
	fields: Record<string, unknown>,
	options: DownloadOptions
): PrefillOutcome<DownloadDraft> {
	const extra = unknownKeys(fields, DL_KEYS);
	if (extra) return fail(extra);
	const values: DownloadDraft = {};
	if (fields.market !== undefined) {
		if (
			!text(fields.market, 64) ||
			(fields.market !== '' && !options.markets.includes(fields.market))
		)
			return fail('unknown market');
		values.market = fields.market;
	}
	if (fields.symbols !== undefined) {
		const s = fields.symbols;
		if (
			!Array.isArray(s) ||
			s.length > 50 ||
			!s.every((x) => typeof x === 'string' && SYMBOL.test(x))
		)
			return fail('symbols must be up to 50 symbol names');
		values.symbols = [...new Set(s as string[])];
	}
	if (fields.periods !== undefined) {
		const p = fields.periods;
		if (
			!Array.isArray(p) ||
			!p.length ||
			!p.every((x) => typeof x === 'string' && options.periods.includes(x))
		)
			return fail(`periods must be among ${options.periods.join(', ')}`);
		values.periods = options.periods.filter((x) => (p as string[]).includes(x));
	}
	for (const [key, target] of [
		['start_time', 'startTime'],
		['end_time', 'endTime']
	] as const) {
		if (fields[key] === undefined) continue;
		if (!text(fields[key], 20) || !WALL.test(fields[key] as string))
			return fail(`${key} must look like 2025-01-31 or 2025-01-31 08:00`);
		values[target] = fields[key] as string;
	}
	return Object.keys(values).length
		? { ok: true, values, fields: Object.keys(fields) }
		: fail('no fields');
}
