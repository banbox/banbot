import * as m from '$lib/paraglide/messages.js';
import { alerts } from '$lib/stores/alerts';
import { getApi, postApi } from '$lib/netio';
import { site } from '$lib/stores/site';
import { get } from 'svelte/store';

export interface GroupItem {
	title: string;
	winCount: number;
	orderNum: number;
	profitPctSum: number;
	profitSum: number;
	costSum: number;
	sharpe: number;
	sortino: number;
	ulcerIndex?: number | null;
	ulcerPerformanceIndex?: number | null;
}

export interface BackTestPlots {
	available: number[];
	jobNum: number;
	labels: string[];
	odNum: number[];
	profit: number[];
	real: number[];
	unrealizedPOL: number[];
	withDraw: number[];
}

export interface BacktestDetail {
	distortionWarnings?: unknown;
	pairGrps: GroupItem[];
	dateGrps: GroupItem[];
	profitGrps: GroupItem[];
	enterGrps: GroupItem[];
	exitGrps: GroupItem[];
	plots: BackTestPlots;
	totProfit: number;
	totProfitPct: number;
	/** set when the funds never got a rate to the base currency: totProfitPct and totalInvest mean nothing */
	returnUnavailable?: string;
	winRatePct: number;
	orderNum: number;
	maxDrawDownPct: number;
	maxDrawDownVal: number;
	sharpeRatio: number;
	sortinoRatio: number;
	/** Steady score (stats.CalcSteadyScore); absent from old reports. */
	steadyScore?: number | null;
	ulcerIndex?: number | null;
	ulcerPerformanceIndex?: number | null;
	startMS: number;
	endMS: number;
	totalInvest: number;
	maxReal: number;
	totFee: number;
	barNum: number;
	maxOpenOrders: number;
	totCost: number;
	showDrawDownPct: number;
	showDrawDownVal: number;
	finBalance: number;
	finWithdraw: number;
	/** Observation-day returns, rows of [UTC day end ms, simple return as a fraction]; absent from old reports. */
	dailyReturns?: [number, number][] | null;
	/** Observation days per year Sharpe / Sortino / annualReturnPct are scaled to (365 for 24x7 markets). */
	annualDays?: number;
	/** calendar, calendar_unresolved, calendar_uncovered, no_orders or no_bars. */
	annualDaysSource?: string;
	/** Annualised return in percent over the observation days (method annualReturnMethod); null with annualReturnReason. */
	annualReturnPct?: number | null;
	annualReturnDays?: number;
	annualReturnMethod?: string;
	/** no_observations, too_short (< 30 observation days), total_loss, no_annual_days or overflow; "" with a value. */
	annualReturnReason?: string;
	dailyEquity?: [number, number][];
	/** Orders the ledger refused, by typed reason code. */
	rejectCounts?: Record<string, number>;
	/** Settlement currencies without a rate to the base currency: their orders are excluded from the money totals. */
	fxUnavailable?: string[];
	/** Per-strategy / per-market daily contribution (schema_version 1); absent from reports that predate it. */
	strategyEquity?: unknown;
}

export interface BackTestTask {
	id: number;
	mode: string;
	status: number;
	pairs: string;
	periods: string;
	strats: string;
	config: string;
	args: string;
	path: string;
	createAt: number;
	startAt: number;
	stopAt: number;
	leverage: number;
	stakeAmount: number;
	walletAmount: number;
	totalInvest: number;
	barNum: number;
	orderNum: number;
	maxOpenOrders: number;
	totProfit: number;
	totProfitPct: number;
	profitRate: number;
	winRate: number;
	maxDrawdown: number;
	maxDrawDownVal: number;
	showDrawDownPct: number;
	showDrawDownVal: number;
	sharpe: number;
	sortinoRatio: number;
	/** Steady score (stats.CalcSteadyScore); absent from old reports. */
	steadyScore?: number | null;
	ulcerIndex?: number | null;
	ulcerPerformanceIndex?: number | null;
	totCost: number;
	totFee: number;
}

/** Market of the runtime as the server reports it. */
export interface MarketRef {
	label: string;
	profile?: string;
	data_venue: string;
	trade_venue?: string;
	type?: string;
}

export interface SymbolView {
	sid: number;
	/** Listing scope of the instrument. */
	scope: string;
	asset?: string;
	kind?: string;
	/** Market label; empty for an instrument outside every market of the runtime. */
	market: string;
	/** Data venue the instrument is reached through. */
	venue: string;
	symbol: string;
	combined: boolean;
	list_ms: number;
	delist_ms: number;
}

export function showPairs(pairs: string) {
	if (!pairs) return '';
	const symbols = ' ' + m.symbols();
	if (pairs.startsWith('num_')) {
		return pairs.substring(4) + symbols;
	} else if (pairs.startsWith('top_')) {
		return 'Top' + pairs.substring(4) + symbols;
	} else {
		return pairs;
	}
}

/** The head of the newest failed build's compiler output, or null when it cannot be read. */
async function lastBuildError() {
	const list = await getApi('/dev/tasks', { mode: 'build', status: 4 });
	const id = list.code === 200 ? list.items?.[0]?.id : undefined;
	if (!id) return null;
	const task = await getApi('/dev/task', { id: String(id) });
	const log = task.code === 200 ? String((task as { log?: string }).log ?? '').trim() : '';
	if (!log) return null;
	return { id: String(id), output: log.split('\n').slice(0, 8).join('\n') };
}

export async function clickCompile() {
	const siteShot = get(site);
	if (siteShot.building) {
		alerts.warning(m.already_building());
		return true;
	}
	site.update((s) => {
		s.compileNeed = false;
		s.dirtyBin = false;
		return s;
	});
	const res = await postApi('/dev/build', {});
	if (res.code !== 200) {
		console.error('build failed', res);
		const failed = await lastBuildError();
		// the compiler output names the file and line; keep it on screen until closed
		if (failed) alerts.error(m.ux19_build_failed({ id: failed.id, output: failed.output }), 0);
		else alerts.error(res.msg || 'build failed');
		return false;
	}
	return true;
}
