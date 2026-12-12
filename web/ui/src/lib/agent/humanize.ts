// Plain-language classification of assistant tool calls. The conversation shows
// "Looking up your backtest results" instead of a tool name; writes are marked.
// Pure: groups map to messages in the panel.

export type ToolGroup =
	| 'backtest_read'
	| 'backtest_run'
	| 'data_read'
	| 'data_write'
	| 'strategy_read'
	| 'strategy_write'
	| 'script_read'
	| 'script_try'
	| 'script_write'
	| 'deploy_preview'
	| 'deploy_write'
	| 'setup_read'
	| 'setup_write'
	| 'live_read'
	| 'live_write'
	| 'safety_read'
	| 'safety_write'
	| 'generic_read'
	| 'generic_write';

const EXACT: Record<string, ToolGroup> = {
	script_run: 'script_try',
	script_validate: 'script_read',
	script_api_ref: 'script_read',
	put_script: 'script_write',
	activate_script: 'script_write',
	rollback_script: 'script_write',
	disable_script: 'script_write',
	preview_deploy: 'deploy_preview',
	start_deploy: 'deploy_write',
	stop_deploy: 'deploy_write',
	preview_setup_config: 'setup_read',
	test_setup: 'setup_read',
	apply_setup_config: 'setup_write',
	get_kill_switch: 'safety_read',
	list_script_preauth: 'safety_read',
	trip_kill_switch: 'safety_write',
	revoke_script_preauth: 'safety_write',
	propose_script_preauth: 'safety_write',
	submit_backtest: 'backtest_run',
	submit_backtest_batch: 'backtest_run',
	submit_backtest_grid: 'backtest_run',
	submit_optimize: 'backtest_run',
	rerun_backtest: 'backtest_run',
	cancel_task: 'backtest_run',
	factor_research_submit: 'backtest_run',
	delete_bt_reports: 'backtest_run',
	update_bt_note: 'backtest_run',
	submit_data_download: 'data_write',
	run_data_maintenance: 'data_write',
	start_trade_download: 'data_write',
	create_strategy: 'strategy_write',
	save_strategy_source: 'strategy_write',
	manage_strategy_file: 'strategy_write',
	build: 'strategy_write',
	close_all_orders: 'live_write',
	close_order: 'live_write',
	force_enter: 'live_write',
	set_job_enabled: 'live_write',
	set_job_params: 'live_write',
	set_trading_switch: 'live_write',
	refresh_wallet: 'live_read',
	backtest_preflight: 'backtest_read',
	calc_indicator: 'data_read'
};

/** Tools that move money or stop/start trading: shown with the strongest marking. */
export const TRADING_WRITES: ReadonlySet<string> = new Set([
	'close_all_orders',
	'close_order',
	'force_enter',
	'set_job_enabled',
	'set_job_params',
	'set_trading_switch'
]);

export function toolGroup(name: string | undefined): ToolGroup {
	if (!name) return 'generic_read';
	if (EXACT[name]) return EXACT[name];
	if (/backtest|optimize|opt_|task_center|^list_tasks$|^get_task$/.test(name))
		return 'backtest_read';
	if (/script|skill|kb$/.test(name)) return 'script_read';
	if (/strategy|factor|config_schema/.test(name)) return 'strategy_read';
	if (/kline|series|symbol|coverage|indicator/.test(name)) return 'data_read';
	if (/deploy/.test(name)) return 'deploy_preview';
	if (/setup|onboarding/.test(name)) return 'setup_read';
	if (/order|balance|position|wallet|job|node|operation|inspect|risk|exec|status/.test(name))
		return 'live_read';
	return /^(get|list|query|search|read|inspect|check|calc|preview)_/.test(name)
		? 'generic_read'
		: 'generic_write';
}

/** A call that changes something (or asks to), as opposed to reading or a dry run. */
export function isWriteGroup(group: ToolGroup): boolean {
	return /_(write|run)$/.test(group) && group !== 'script_try';
}

export type ToolInfo = { group: ToolGroup; write: boolean; trading: boolean };

export function describeTool(name: string | undefined): ToolInfo {
	const group = toolGroup(name);
	return { group, write: isWriteGroup(group), trading: !!name && TRADING_WRITES.has(name) };
}

export type ResultLite = { error?: { reason?: string } | null; data?: unknown } | undefined;

/** The call was refused because the kill switch is on. */
export function isKillSwitchResult(result: ResultLite): boolean {
	const reason = result?.error?.reason;
	return typeof reason === 'string' && /kill_switch/.test(reason);
}
