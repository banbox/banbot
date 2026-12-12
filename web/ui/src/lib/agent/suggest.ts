// One-click questions for an empty assistant conversation, chosen by page.
// Pure: returns message keys (suffixes of sg_*) so tests need no i18n runtime.

export type PageKind =
	| 'backtest_new'
	| 'backtest_item'
	| 'backtest'
	| 'data'
	| 'optimize'
	| 'trade'
	| 'script'
	| 'tasks'
	| 'kline'
	| 'strategy'
	| 'research'
	| 'live_order'
	| 'live_approvals'
	| 'live_script'
	| 'live_kline'
	| 'live_risk'
	| 'live';

/** Path without a locale prefix, query or trailing slash. */
export function cleanPath(page: string | undefined): string {
	const path = (page ?? '/').split(/[?#]/)[0].replace(/^\/(?:zh-CN|en-US)(?=\/|$)/, '') || '/';
	return path.length > 1 ? path.replace(/\/+$/, '') : path;
}

export function pageKind(page: string | undefined, live: boolean): PageKind {
	const path = cleanPath(page);
	if (live) {
		if (path.startsWith('/dash/order')) return 'live_order';
		if (path.startsWith('/dash/approvals')) return 'live_approvals';
		if (path.startsWith('/dash/script')) return 'live_script';
		if (path.startsWith('/dash/kline')) return 'live_kline';
		if (path.startsWith('/dash/risk') || path.startsWith('/dash/exec')) return 'live_risk';
		return 'live';
	}
	if (path === '/backtest/new') return 'backtest_new';
	if (path.startsWith('/backtest/item')) return 'backtest_item';
	if (path.startsWith('/backtest')) return 'backtest';
	if (path.startsWith('/data')) return 'data';
	if (path.startsWith('/optimize')) return 'optimize';
	if (path.startsWith('/trade')) return 'trade';
	if (path.startsWith('/script')) return 'script';
	if (path.startsWith('/tasks')) return 'tasks';
	if (path.startsWith('/kline')) return 'kline';
	if (path.startsWith('/strategy')) return 'strategy';
	return 'research';
}

const SUGGESTIONS: Record<PageKind, string[]> = {
	research: ['bt_recent', 'data_cover', 'strategy_list', 'script_idea'],
	backtest: ['bt_recent', 'bt_compare', 'bt_failed', 'bt_new'],
	backtest_new: ['bt_fill', 'bt_cfg_check', 'data_cover', 'strategy_list'],
	backtest_item: ['item_explain', 'item_drawdown', 'item_improve', 'item_optimize'],
	data: ['data_cover', 'data_gaps', 'data_download', 'data_latest'],
	optimize: ['opt_best', 'opt_overfit', 'opt_new', 'bt_recent'],
	trade: ['deploy_preview', 'deploy_check', 'deploy_runs'],
	script: ['script_idea', 'script_list', 'script_safe', 'script_try'],
	tasks: ['tasks_status', 'tasks_failed', 'bt_recent'],
	kline: ['kline_mark', 'script_idea', 'data_cover'],
	strategy: ['strategy_list', 'strategy_explain', 'bt_new', 'opt_new'],
	live: ['live_inspect', 'live_risk', 'live_orders', 'live_pause'],
	live_order: ['order_explain', 'live_orders', 'live_risk', 'live_pause'],
	live_approvals: ['appr_pending', 'live_risk', 'live_orders'],
	live_script: ['live_script_list', 'live_script_safe', 'live_inspect'],
	live_kline: ['live_inspect', 'live_orders', 'live_risk'],
	live_risk: ['live_risk', 'live_inspect', 'live_pause', 'live_orders']
};

/** 3 to 4 distinct question keys for the page the user is on. */
export function suggestionKeys(page: string | undefined, live: boolean): string[] {
	return [...SUGGESTIONS[pageKind(page, live)]];
}
