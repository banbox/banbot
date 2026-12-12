export const diagnosticPages = [
	'strat_job',
	'order',
	'kline',
	'series',
	'log',
	'audit',
	'exec'
] as const;
export type DiagnosticPage = (typeof diagnosticPages)[number];

export type DiagnosticContext = {
	pair?: string;
	tf?: string;
	strategy?: string;
	sid?: number;
	order_id?: string;
	start_ms?: number;
	end_ms?: number;
};

type Scope = { url: string; account: string };
type Query = Pick<URLSearchParams, 'get' | 'has'>;

function nodeAddress(value: string): string {
	try {
		const url = new URL(value);
		if (
			!['http:', 'https:'].includes(url.protocol) ||
			url.username ||
			url.password ||
			url.search ||
			url.hash
		)
			return '';
		return url.href;
	} catch {
		return '';
	}
}

export function diagnosticScope(params: Query): Scope | undefined {
	if (!params.has('node') && !params.has('account')) return;
	return { url: params.get('node') ?? '', account: params.get('account') ?? '' };
}

export function matchesDiagnosticScope(scope: Scope, selected: Scope): boolean {
	return Boolean(
		scope.url &&
		scope.account &&
		scope.url === nodeAddress(selected.url) &&
		scope.account === selected.account
	);
}

export function positiveInteger(value: string | null): number | undefined {
	if (!value || !/^[1-9]\d*$/.test(value)) return;
	const parsed = Number(value);
	if (Number.isSafeInteger(parsed)) return parsed;
}

function hasControlChar(value: string): boolean {
	for (let i = 0; i < value.length; i++) {
		const c = value.charCodeAt(i);
		if (c <= 0x1f || c === 0x7f) return true;
	}
	return false;
}

function contextText(value: string | null): string | undefined {
	if (value && value.length <= 200 && !hasControlChar(value)) return value;
}

export function readDiagnostics(params: Query): DiagnosticContext {
	const start = positiveInteger(params.get('start_ms'));
	const end = positiveInteger(params.get('end_ms'));
	const order = params.get('order_id');
	const invalidRange = start !== undefined && end !== undefined && end <= start;
	return {
		pair: contextText(params.get('pair')),
		tf: contextText(params.get('tf')),
		strategy: contextText(params.get('strategy')),
		order_id: order && /^[1-9]\d{0,18}$/.test(order) ? order : undefined,
		sid: positiveInteger(params.get('sid')),
		start_ms: invalidRange ? undefined : start,
		end_ms: invalidRange ? undefined : end
	};
}

export function diagnosticHref(
	target: DiagnosticPage,
	scope: Scope,
	context: DiagnosticContext
): string {
	const params = new URLSearchParams();
	if (scope.url || scope.account) {
		params.set('node', nodeAddress(scope.url));
		params.set('account', scope.account);
	}
	for (const [key, value] of Object.entries(context)) {
		if (value !== undefined) params.set(key, String(value));
	}
	const query = params.toString();
	return `/dash/${target}${query ? '?' + query : ''}`;
}

export function diagnosticFailure(
	code: number,
	message = ''
): 'permission' | 'offline' | 'failure' {
	if (code === 401 || code === 403) return 'permission';
	if (
		code === 0 ||
		code === 502 ||
		code === 503 ||
		code === 504 ||
		(code === 400 && /\[no response\]/i.test(message))
	)
		return 'offline';
	return 'failure';
}

export function orderDiagnostics(
	order: {
		id: number;
		symbol: string;
		timeframe: string;
		strategy: string;
		sid: number;
		enter_at: number;
		exit_at: number;
	},
	now = Date.now()
): DiagnosticContext {
	const padding = 5 * 60_000;
	return {
		order_id: String(order.id),
		pair: order.symbol,
		tf: order.timeframe,
		strategy: order.strategy,
		sid: order.sid,
		start_ms: order.enter_at > padding ? order.enter_at - padding : undefined,
		end_ms: (order.exit_at || now) + padding
	};
}

export function linkedOrderDiagnostics(
	order: Parameters<typeof orderDiagnostics>[0],
	link: DiagnosticContext
): DiagnosticContext {
	const context = orderDiagnostics(order);
	if (link.order_id === context.order_id) {
		context.start_ms = link.start_ms ?? context.start_ms;
		context.end_ms = link.end_ms ?? context.end_ms;
	}
	return context;
}
