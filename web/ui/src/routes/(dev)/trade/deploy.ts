export type Source = 'strategy' | 'backtest' | 'trial';
export type Environment = 'prod' | 'test';

export type OptionMarket = { label: string; venue: string; type: string };

export type Options = {
	markets: OptionMarket[];
	strategies: string[];
	revision: string;
	paper_accounts: string[];
	live_accounts: string[];
};

export type Check = {
	area: 'config' | 'data' | 'account';
	code: string;
	status: 'pass' | 'warn' | 'fail';
	/** the market or account a check belongs to; absent for deployment-wide checks */
	market?: string;
	account?: string;
};

export type PlanMarket = { label: string; venue: string; type: string; account: string };

export type Preview = {
	id: string;
	checks: Check[];
	config: string;
	can_start: boolean;
	markets: PlanMarket[];
};
export type LiveMarket = PlanMarket & { ready: boolean; checks: Check[] };
export type LivePreview = { diff: string; checks: Check[]; markets: LiveMarket[] };

export type RunMarket = {
	label?: string;
	venue?: string;
	type?: string;
	account: string;
	lifecycle?: Run['lifecycle'];
};

export type Run = {
	id: string;
	account: string;
	/** one section per market (records of older runs have one section without label) */
	markets?: RunMarket[];
	status: 'starting' | 'running' | 'stopping' | 'stopped' | 'exited' | 'failed';
	log: string;
	error?: string;
	lifecycle?: { current: { events?: { kind: string; result: string; at_ms?: number }[] } | null };
	dash_url?: string;
	exit_code?: number;
};

/**
 * The account of every market of a multi-market deployment: `account` is the first market's, `accounts` names the
 * others by label. Undefined while a market has no account (single-market deployments use one account directly).
 */
export function marketAccounts(markets: OptionMarket[], selected: Record<string, string>) {
	if (!markets.length || markets.some((market) => !selected[market.label])) return;
	const [first, ...rest] = markets;
	const accounts = Object.fromEntries(rest.map((market) => [market.label, selected[market.label]]));
	return { account: selected[first.label], accounts: rest.length ? accounts : undefined };
}

/** Whether every market of a multi-market deployment is ready to be taken live. */
export const marketsReady = (markets: LiveMarket[]) => markets.every((market) => market.ready);

export function preselection(params: Pick<URLSearchParams, 'get'>) {
	const strategy = params.get('strategy') ?? '';
	const trial = params.get('trial') ?? '';
	const optimization = params.get('optimization');
	const task = params.get('task_id') ?? params.get('id');
	const source =
		params.get('source') ?? (trial || optimization ? 'trial' : task ? 'backtest' : 'strategy');
	if (source === 'trial')
		return { source, strategy: '', taskId: taskId(optimization ?? task), trial } as const;
	if (source === 'backtest')
		return { source, strategy: '', taskId: taskId(task), trial: '' } as const;
	return { source: 'strategy', strategy, taskId: undefined, trial: '' } as const;
}

function taskId(value: string | null) {
	const id = Number(value);
	return value && /^\d+$/.test(value) && Number.isSafeInteger(id) && id > 0 ? id : undefined;
}

export function previewRequest(
	source: Source,
	selection: { strategy: string; revision?: string; taskId?: number; trial: string },
	account: string,
	port?: number,
	accounts?: Record<string, string>
) {
	if (!account || port === undefined || !Number.isInteger(port) || port < 1024 || port > 65535)
		return;
	const target = { account, port, ...(accounts ? { accounts } : {}) };
	if (source === 'strategy') {
		if (!selection.strategy) return;
		return {
			...target,
			source,
			strategy: selection.strategy,
			revision: selection.revision || undefined
		};
	}
	if (!Number.isSafeInteger(selection.taskId) || !selection.taskId || selection.taskId < 1) return;
	if (source === 'backtest') return { ...target, source, task_id: selection.taskId };
	if (selection.trial)
		return { ...target, source, task_id: selection.taskId, trial: selection.trial };
}

export const canStop = (status: Run['status']) => status === 'starting' || status === 'running';
export const isActive = (status: Run['status']) => canStop(status) || status === 'stopping';

export function dashboardHref(value?: string) {
	if (!value || /[\\\s]/.test(value)) return;
	if (value.startsWith('/') && !value.startsWith('//')) return value;
	try {
		const url = new URL(value);
		if (url.protocol === 'http:' || url.protocol === 'https:') return value;
	} catch {
		return;
	}
}
