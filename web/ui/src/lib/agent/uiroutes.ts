// Display-only navigation targets for the assistant. Names, not URLs: the
// backend and this table agree on what a session may open, and an ID can only
// ever become a query value of a known page.

export const RESEARCH_ROUTES: Record<string, { path: string; id?: 'required' }> = {
	backtest_item: { path: '/backtest/item', id: 'required' },
	backtest: { path: '/backtest' },
	backtest_new: { path: '/backtest/new' },
	tasks: { path: '/tasks' },
	strategy: { path: '/strategy' },
	data: { path: '/data' },
	optimize: { path: '/optimize' },
	factor: { path: '/factor' },
	deploy: { path: '/trade' },
	script: { path: '/script' },
	setting: { path: '/setting' }
};

export const LIVE_ROUTES: Record<string, { path: string; id?: 'optional'; numeric?: boolean }> = {
	advice: { path: '/dash/advice' },
	order: { path: '/dash/order', id: 'optional', numeric: true },
	approvals: { path: '/dash/approvals', id: 'optional' },
	script: { path: '/dash/script' },
	setting: { path: '/dash/setting' }
};

const numericID = /^[1-9][0-9]{0,17}$/;
const opaqueID = /^[A-Za-z0-9_-]{1,64}$/;

/** Returns the in-app path for a route name, or undefined when it is not allowed. */
export function resolveUIRoute(route: unknown, id: unknown, live: boolean): string | undefined {
	if (typeof route !== 'string' || !Object.hasOwn(live ? LIVE_ROUTES : RESEARCH_ROUTES, route))
		return undefined;
	if (id !== undefined && id !== null && typeof id !== 'string') return undefined;
	const text = id ?? '';
	if (live) {
		const entry = LIVE_ROUTES[route];
		if (!entry.id) return text ? undefined : entry.path;
		if (!text) return entry.path;
		if (entry.numeric ? !numericID.test(text) : !opaqueID.test(text)) return undefined;
		return `${entry.path}?id=${encodeURIComponent(text)}`;
	}
	const entry = RESEARCH_ROUTES[route];
	if (entry.id) return numericID.test(text) ? `${entry.path}?id=${text}` : undefined;
	return text ? undefined : entry.path;
}
