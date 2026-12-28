<script lang="ts">
	import { tabKeys } from '$lib/ui/a11y';
	import { offsetCursor } from '$lib/cursor';
	import { leverageText, rejectRows } from '$lib/dash/account-snapshot';
	import { rejectLabel } from '$lib/dash/reject-label';
	import FramePanel from '$lib/backtest/FramePanel.svelte';
	import { displayTimezone } from '$lib/stores/timezone';
	import { page } from '$app/state';
	import { resolve } from '$app/paths';
	import { browser } from '$app/env';
	import { getContext, onMount, untrack } from 'svelte';
	import { replaceState } from '$app/navigation';
	import { tabUrl } from '$lib/tab-url';
	import { getApi } from '$lib/netio';
	import { alerts } from '$lib/stores/alerts';
	import CodeMirror from '$lib/dev/CodeMirror.svelte';
	import Icon from '$lib/Icon.svelte';
	import { oneDark } from '@codemirror/theme-one-dark';
	import type { Extension } from '@codemirror/state';
	import * as m from '$lib/paraglide/messages.js';
	import Chart from '$lib/kline/Chart.svelte';
	import { showPairs } from '$lib/dev/common';
	import type { BacktestDetail, BackTestTask, SymbolView } from '$lib/dev/common';
	import { InOutOrderDetail, type InOutOrder } from '$lib/order';
	import TradeSummary from '$lib/order/TradeSummary.svelte';
	import { simulatedOrderLifecycle } from '$lib/order/lifecycle';
	import { TreeView, type Tree, type Node, buildTree } from '$lib/treeview';
	import { writable } from 'svelte/store';
	import RangeSlider from '$lib/dev/RangeSlider.svelte';
	import { ChartCtx, ChartSave } from '$lib/kline/chart';
	import { persisted } from 'svelte-persisted-store';
	import { chartPalette, makePeriod } from '$lib/kline/coms';
	import { derived as storeDerived } from 'svelte/store';
	import { fmtDateStr, fmtDuration, parseInputTime, formatLogTimes } from '$lib/dateutil';
	import type { OverlayCreate } from 'klinecharts';
	import type { TradeInfo } from '$lib/kline/types';
	import { pagination } from '$lib/Snippets.svelte';
	import { getFirstValid, fmtNumber, fmtNum, fmtPct } from '$lib/common';

	import type { UnifiedBacktestReport } from '$lib/dev/types';
	import UnifiedReport from '$lib/results/UnifiedReport.svelte';
	import AdviceBlock from '$lib/results/AdviceBlock.svelte';
	import { adviceWarnings, readAdviceRun, type AdviceRun } from '$lib/results/advice-report';
	import { readUnifiedReport, riskMetric } from '$lib/results/report';
	import {
		backtestSignals,
		backtestSnapshot,
		cancelBacktest,
		cancelled,
		isActive
	} from '$lib/backtest/api';
	import { backtestDraftSearch, paperDeployHref, researchTaskID } from '$lib/backtest/research';
	import SignalLayers, { type SignalChartWindow } from '$lib/backtest/SignalLayers.svelte';
	import SignalTable from '$lib/backtest/SignalTable.svelte';
	import { signalBarTime, type SignalRecord } from '$lib/backtest/signals';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { modals } from '$lib/stores/modals';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import BenchmarkControl from '$lib/results/BenchmarkControl.svelte';
	import ResearchChart from '$lib/results/ResearchChart.svelte';
	import TrialReport from '$lib/optimize/TrialReport.svelte';
	import RunProvenance from '$lib/backtest/RunProvenance.svelte';
	import ReportDownload from '$lib/results/ReportDownload.svelte';
	import ReturnAnalytics from '$lib/results/ReturnAnalytics.svelte';
	import RunCardPanel from '$lib/results/RunCard.svelte';
	import DistortionWarnings from '$lib/results/DistortionWarnings.svelte';
	import { distortionWarnings } from '$lib/results/distortion';
	import { readRunCard, type RunCard } from '$lib/results/run-card';
	import StrategyEquity from '$lib/results/StrategyEquity.svelte';
	import SeriesOverlay from '$lib/results/SeriesOverlay.svelte';
	import {
		fillSummaryRows,
		metricExportRows,
		orderExportRows,
		recordedFillRows,
		type ReportOrder
	} from '$lib/results/report-download';
	import {
		PageHeader,
		Panel,
		EmptyState,
		Kpi,
		DateTimeInput,
		Notice,
		Disclosure,
		Trunc,
		CopyButton,
		Tip
	} from '$lib/ui';
	import { annualReturnView } from '$lib/results/return-stats';
	import {
		drawdownPoints,
		equityPoints,
		normalizeWindow,
		returnPoints,
		type Benchmark,
		type TimeWindow
	} from '$lib/results/research';

	let id = $state('');
	let btPath = $state('');
	let detail = $state<BacktestDetail | null>(null);
	const rejectItems = $derived(rejectRows(detail?.rejectCounts));
	let unified = $state<UnifiedBacktestReport | null>(null);
	let invalidUnified = $state<unknown>(null);
	let activeTab = $state('overview');
	let theme: Extension = oneDark;
	let configText = $state('');
	let editor: CodeMirror | null = $state(null);
	let task = $state<BackTestTask | null>(null);
	let lifecycle = $state(0);
	let cancelling = $state(false);
	let checkingStatus = false;
	// 首次读取状态失败时的提示；loadingDetail 期间显示骨架；tabSynced 之后才把当前 tab 写回地址栏
	let statusError = $state('');
	let loadingDetail = $state(false);
	let tabSynced = $state(false);
	let exsMap = $state<Record<string, SymbolView> | null>(null);
	let runInfo = $state<{
		inputs: Record<string, unknown>;
		durationMS?: number;
		totalFee?: number;
	}>();
	let resultSource = $state('');
	let runCard = $state.raw<RunCard | null>(null);
	let adviceRun = $state.raw<AdviceRun | null>(null);
	let benchmark = $state<Benchmark | null>(null);
	let windowStart = $state('');
	let windowEnd = $state('');
	let windowError = $state(false);
	let orderRequest = 0;
	const optimization = $derived(browser ? (page.url.searchParams.get('optimization') ?? '') : '');
	const trial = $derived(browser ? (page.url.searchParams.get('trial') ?? '') : '');
	const equity = $derived(equityPoints(detail));
	const bounds = $derived<TimeWindow>([
		task?.startAt || detail?.startMS || 0,
		task?.stopAt || detail?.endMS || 0
	]);
	const selectedDate = (ms: number) => fmtDateStr(ms, 'YYYY-MM-DDTHH:mm:ss', $displayTimezone);

	function showResearchValue(value: unknown) {
		if (value == null || value === '') return '-';
		return typeof value === 'object' ? JSON.stringify(value) : String(value);
	}

	// 策略代码相关状态
	let treeData = writable<Tree>({ children: [] });
	let treeActive = $state('');
	let stratCodeContent = $state('');

	// 订单列表相关状态
	let orders = $state<ReportOrder[]>([]);
	let loadingOrders = $state(false);
	let orderError = $state('');
	let pairOrders = $state<InOutOrder[]>([]);
	let total = $state(0);
	let currentPage = $state(1);
	let pageSize = $state(20);
	let symbol = $state('');
	let strategy = $state('');
	let enterTag = $state('');
	let exitTag = $state('');
	let startMS = $state(0);
	let endMS = $state(0);
	const selection = $derived<TimeWindow | null>(
		startMS > 0 && endMS > startMS ? [startMS, endMS] : null
	);
	let odNums = $state<number[]>();

	// 排序相关状态
	let sortField = $state('');
	let sortOrder = $state<'asc' | 'desc'>('asc');

	// 时间筛选器状态
	let startDate = $state('');
	let endDate = $state('');

	// 日志相关状态
	let logs = $state('');
	let logCursor = $state('');
	let logMore = $state(true);
	let loadingLogs = $state(false);
	let logStatus = $state('');
	let logError = $state(false);
	let datedLogs = $state(false);
	let logRequest = 0;
	let assetsOpen = $state(false);

	// K线图相关状态
	let detailOrder = $state<ReportOrder | null>(null);
	let drawOrder = $state<InOutOrder | null>(null);
	let clickOrder = $state<number>(0);
	let timeRange = $state({ start: 0, end: 1000 });
	let showOrderModal = $state(false);
	let drawMultiple = $state(true);
	let signalWindow = $state.raw<SignalChartWindow | null>(null);
	let showSignals = $state(true);
	let showFills = $state(true);
	let signalAvailable = $state<boolean>();
	let checkingSignals = false;
	let focusTime: number | undefined;
	let chartOrderRequest = 0;
	let ordersDrawn = false;
	const TRADE_GROUP = 'ban_trades';

	const kcCtx = writable<ChartCtx>(new ChartCtx());
	let saveRaw = new ChartSave();
	saveRaw.key = 'chart';
	const kcSave = persisted(saveRaw.key, saveRaw);
	let kc = $state<Chart | null>(null);

	let activeGroupTab = $state<'pairs' | 'dates' | 'profits' | 'enters' | 'exits'>('pairs');
	const groupRows = $derived.by(() => {
		const groups = {
			pairs: detail?.pairGrps,
			dates: detail?.dateGrps,
			profits: detail?.profitGrps,
			enters: detail?.enterGrps,
			exits: detail?.exitGrps
		}[activeGroupTab];
		const hasRiskMetrics = activeGroupTab !== 'dates' && activeGroupTab !== 'profits';
		return (groups ?? []).map((group) => ({
			group: group.title,
			order_count: group.orderNum,
			win_rate_pct: group.orderNum ? (group.winCount * 100) / group.orderNum : null,
			total_profit: group.profitSum,
			return_on_cost_pct: group.costSum ? (group.profitSum * 100) / group.costSum : null,
			sharpe: hasRiskMetrics ? (group.sharpe ?? null) : null,
			sortino: hasRiskMetrics ? (group.sortino ?? null) : null,
			ulcer_index_pct: hasRiskMetrics ? (group.ulcerIndex ?? null) : null
		}));
	});

	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({
			symbol: symbol || undefined,
			start_ms: startMS || detail?.startMS || task?.startAt || undefined,
			end_ms: endMS || detail?.endMS || task?.stopAt || undefined
		});
		return () => setAgentContext?.({});
	});

	onMount(() => {
		if (optimization && trial) return;
		id = page.url.searchParams.get('id') || '';
		void refreshStatus(true);
		const timer = setInterval(() => {
			if (isActive(lifecycle) && !cancelling) void refreshStatus();
		}, 3000);
		return () => clearInterval(timer);
	});

	async function refreshStatus(initial = false) {
		if (checkingStatus) return;
		checkingStatus = true;
		try {
			const rsp = await backtestSnapshot(id);
			if (rsp.code !== 200) {
				if (initial) {
					statusError = rsp.msg || m.bt_request_failed();
					alerts.error(statusError);
				}
				return;
			}
			statusError = '';
			if (cancelling && !initial) return;
			const old = lifecycle;
			lifecycle = rsp.data.status;
			if (lifecycle === cancelled) return;
			if (isActive(lifecycle)) {
				if (initial) setActiveTab('logs');
			} else if (initial || old !== lifecycle) {
				loadingDetail = true;
				try {
					await loadDetail();
				} finally {
					loadingDetail = false;
				}
				if (initial) applyUrlTab();
			}
			if (initial) tabSynced = true;
		} finally {
			checkingStatus = false;
		}
	}

	// 深链：?tab=orders 之类直接打开对应页签；旧的 enters 页签已并入收益分析
	function applyUrlTab() {
		let tab = page.url.searchParams.get('tab');
		if (tab === 'enters') tab = 'assets';
		if (tab && tab !== activeTab && navItems.some((item) => item.id === tab)) setActiveTab(tab);
	}

	$effect(() => {
		const tab = activeTab;
		if (!tabSynced) return;
		untrack(() => {
			// replaceState leaves page.url at the last navigation: read the address bar itself
			const url = tabUrl(window.location.href, tab, 'overview');
			if (!url) return;
			try {
				replaceState(url, page.state);
			} catch {
				// 路由尚未就绪时忽略，下次切换页签再同步
			}
		});
	});

	async function cancelTask() {
		if (!(await modals.confirm(m.bt_confirm_cancel({ id })))) return;
		cancelling = true;
		const rsp = await cancelBacktest(Number(id));
		cancelling = false;
		if (rsp.code !== 200) {
			alerts.error(rsp.msg || m.bt_request_failed());
			await refreshStatus();
			return;
		}
		lifecycle = cancelled;
	}

	async function loadDetail() {
		const rsp = await getApi('/dev/bt_detail', { task_id: id, research: true });
		if (rsp.code != 200) {
			alerts.error(rsp.msg || m.bt_load_failed());
			return;
		}
		btPath = rsp.path;
		detail = rsp.detail;
		unified = readUnifiedReport(rsp.unified);
		invalidUnified = rsp.unified && !unified ? rsp.unified : null;
		if (invalidUnified) alerts.error(m.result_invalid_report());
		task = rsp.task;
		runInfo = rsp.research;
		runCard = readRunCard(rsp.run_card);
		adviceRun = readAdviceRun(rsp.advice);
		resultSource =
			rsp.result_source === 'run.json' || rsp.result_source === 'detail.json'
				? rsp.result_source
				: '';
		exsMap = rsp.exsMap;
		if (detail) {
			odNums = detail.plots?.odNum;
			if (task?.status === 3) activeTab = 'overview';
		} else if (unified || invalidUnified) {
			odNums = [];
			activeTab = 'overview';
		} else {
			odNums = [];
			setActiveTab('logs');
		}
	}

	async function loadLifecycle(orderId: number) {
		const resultIndex = detailOrder?.resultIndex;
		if (resultIndex === undefined) return [];
		const result = await getApi('/dev/bt_order_lifecycle', {
			task_id: id,
			order_id: orderId,
			result: resultIndex
		});
		if (result.code === 404) return [];
		if (result.code !== 200) throw new Error(result.msg);
		return simulatedOrderLifecycle(result.events ?? []);
	}

	async function loadTradeSummary() {
		const start = startMS || parseInputTime(startDate);
		const end = endMS || parseInputTime(endDate ? endDate + 'T23:59:59.999' : '');
		if (Number.isNaN(start) || Number.isNaN(end)) return { code: 400, msg: m.invalid_input_time() };
		return getApi('/dev/bt_order_summary', {
			task_id: id,
			symbol,
			strategy,
			enter_tag: enterTag,
			exit_tag: exitTag,
			start_ms: start,
			end_ms: end
		});
	}

	function orderQuery() {
		const start = startMS || parseInputTime(startDate);
		const end = endMS || parseInputTime(endDate ? endDate + 'T23:59:59.999' : '');
		if (Number.isNaN(start) || Number.isNaN(end)) {
			throw new Error(m.invalid_input_time());
		}
		return {
			task_id: id,
			include_result_index: true,
			symbol,
			strategy,
			enter_tag: enterTag,
			exit_tag: exitTag,
			start_ms: start,
			end_ms: end,
			sort_field: sortField || undefined,
			sort_order: sortField ? sortOrder : undefined
		};
	}

	async function requestOrders(page: number, pageSize: number) {
		const rsp = await getApi('/dev/bt_orders', {
			...orderQuery(),
			cursor: offsetCursor((page - 1) * pageSize),
			limit: pageSize
		});
		if (rsp.code !== 200 || !Array.isArray(rsp.items))
			throw new Error(m.research_orders_unavailable());
		const items: ReportOrder[] = rsp.items.map((order: InOutOrder, index: number) => ({
			...order,
			resultIndex: rsp.result_indices?.[index]
		}));
		return { items, total: rsp.total as number, next: rsp.next_cursor as string | undefined };
	}

	// a new filter or page size restarts from the first page
	function filterOrders() {
		currentPage = 1;
		void loadOrders();
	}

	async function loadOrders() {
		const request = ++orderRequest;
		loadingOrders = true;
		orderError = '';
		try {
			const result = await requestOrders(currentPage, pageSize);
			if (request !== orderRequest) return;
			orders = result.items;
			total = result.total;
		} catch (error) {
			if (request !== orderRequest) return;
			orders = [];
			total = 0;
			orderError = error instanceof Error ? error.message : m.bt_request_failed();
		} finally {
			if (request === orderRequest) loadingOrders = false;
		}
	}

	const orderExportLimit = 10000;
	const orderExportPage = 1000;

	async function loadOrderExport(fills = false) {
		const first = await requestOrders(1, orderExportPage);
		if (first.total > orderExportLimit)
			throw new Error(m.research_export_order_limit({ count: orderExportLimit }));
		const items = [...first.items];
		for (let n = 2; items.length < first.total; n++) {
			const next = await requestOrders(n, orderExportPage);
			if (next.items.length === 0) break;
			items.push(...next.items);
		}
		return fills ? fillSummaryRows(items) : orderExportRows(items);
	}

	async function loadRecordedFillsExport() {
		const query = { task_id: id, symbol, start_ms: selection?.[0], end_ms: selection?.[1] };
		const selectedStrategy = strategy;
		const records: SignalRecord[] = [];
		let cursor: string | undefined;
		for (let page = 0; page < 50; page++) {
			const result = await backtestSignals(query, cursor, 500);
			if (!result.available) throw new Error(m.research_recorded_fills_unavailable());
			records.push(
				...result.records.filter(
					(record) =>
						record.kind === 'fill' && (!selectedStrategy || record.strategy === selectedStrategy)
				)
			);
			cursor = result.next_cursor;
			if (!cursor) return recordedFillRows(records);
		}
		throw new Error(m.research_export_event_limit());
	}

	async function loadConfig() {
		const rsp = await getApi('/dev/bt_config', { task_id: id });
		if (rsp.code != 200) {
			alerts.error(rsp.msg || m.bt_load_failed());
			return;
		}
		configText = rsp.data;
		if (editor) {
			editor.setValue('config.yml', configText);
		}
	}

	async function loadLogs(refresh = false) {
		if (!refresh && (loadingLogs || !logMore)) return;
		if (refresh) {
			logCursor = '';
			logMore = true;
			logs = '';
			logStatus = '';
			datedLogs = false;
		}
		const request = ++logRequest;
		loadingLogs = true;
		logError = false;
		const rsp = await getApi('/dev/bt_logs', {
			task_id: id,
			cursor: logCursor,
			limit: 20480,
			start_ms: selection?.[0],
			end_ms: selection?.[1]
		});
		if (request !== logRequest) return;
		loadingLogs = false;
		if (rsp.code !== 200) {
			logError = true;
			return;
		}
		logStatus = rsp.status ?? '';
		if (logStatus === 'missing') logs = '';
		else logs = rsp.data + logs;
		datedLogs ||= logStatus === 'ok' || logStatus === 'no_match';
		logCursor = rsp.next_cursor ?? '';
		logMore = !!rsp.next_cursor;
	}

	async function loadStratTree() {
		const rsp = await getApi('/dev/bt_strat_tree', { task_id: id });
		if (rsp.code != 200) {
			console.error('load strat tree failed', rsp);
			alerts.error(rsp.msg || m.bt_load_failed());
			return;
		}
		treeData.set(buildTree(rsp.files, true));
	}

	async function onTreeClick(event: { node: Node; collapsed: boolean }) {
		treeActive = event.node.id;
		if (!event.node.id.endsWith('/')) {
			const rsp = await getApi('/dev/bt_strat_text', { task_id: id, path: event.node.id });
			if (rsp.code != 200) {
				alerts.error(rsp.msg || m.bt_load_failed());
				return;
			}
			stratCodeContent = rsp.data;
			if (editor) {
				editor.setValue(event.node.name, stratCodeContent);
			}
		}
	}

	function changeTimeRange(start: number, end: number) {
		const duration = bounds[1] - bounds[0];
		const range = normalizeWindow(
			bounds,
			bounds[0] + (start * duration) / 1000,
			bounds[0] + (end * duration) / 1000
		);
		if (range) selectWindow(range);
	}

	function selectWindow(range: TimeWindow | null) {
		[startMS, endMS] = range ?? [0, 0];
		windowStart = range ? selectedDate(range[0]) : '';
		windowEnd = range ? selectedDate(range[1]) : '';
		windowError = false;
		startDate = endDate = '';
		const duration = bounds[1] - bounds[0];
		if (duration > 0) {
			timeRange.start = range ? ((range[0] - bounds[0]) * 1000) / duration : 0;
			timeRange.end = range ? ((range[1] - bounds[0]) * 1000) / duration : 1000;
		}
		currentPage = 1;
		if (activeTab === 'orders' || activeTab === 'analysis') void loadOrders();
		if (activeTab === 'logs') void loadLogs(true);
		if (activeTab === 'analysis') {
			if (drawOrder) onOrderAnalysis(drawOrder);
			else if (range) showKline(range);
		}
	}

	function applyWindow(event: SubmitEvent) {
		event.preventDefault();
		const start = parseInputTime(windowStart, $displayTimezone);
		const end = parseInputTime(windowEnd, $displayTimezone);
		const range = start > 0 && end > start ? normalizeWindow(bounds, start, end) : null;
		if (range) selectWindow(range);
		else windowError = true;
	}

	function focusOrder(order: InOutOrder) {
		const step = makePeriod(order.timeframe).secs * 1000;
		const range = normalizeWindow(
			bounds,
			order.enter_at - step * 30,
			(order.exit_at || order.enter_at) + step * 10
		);
		if (range) selectWindow(range);
		activeTab = 'analysis';
		onOrderAnalysis(order);
		void loadOrders();
	}

	function showKline(range: TimeWindow, exs?: SymbolView, timeframe?: string) {
		if (!exs)
			exs = Object.values(exsMap ?? {}).find((item) =>
				task?.pairs.split(',').includes(item.symbol)
			);
		if (!exs) return;
		signalWindow = null;
		chartOrderRequest++;
		const period = makePeriod(timeframe || task?.periods.split(',')[0] || '1h');
		kcSave.update((c) => {
			c.symbol = {
				sid: exs.sid,
				market: exs.market,
				exchange: exs.venue,
				ticker: exs.symbol,
				name: exs.symbol,
				shortName: exs.symbol
			};
			c.period = period;
			c.dateStart = fmtDateStr(range[0], 'YYYYMMDD', $displayTimezone);
			c.dateEnd = fmtDateStr(range[1] + 86400000, 'YYYYMMDD', $displayTimezone);
			return c;
		});
		kcCtx.update((c) => {
			[c.timeStart, c.timeEnd] = range;
			c.fireOhlcv += 1;
			return c;
		});
	}

	function formatNumber(num: number | null | undefined, decimals = 2) {
		return fmtNum(num, { digits: decimals });
	}

	function onOrderAnalysis(order: InOutOrder) {
		focusTime = undefined;
		clickOrder = order.id;
		drawOrder = order;
		const exs = exsMap?.[order.symbol];
		if (!exs) {
			alerts.error(`${m.bt_symbol_not_found()}: ${order.symbol}`);
			return;
		}
		const period = makePeriod(order.timeframe);
		const showStartMS = order.enter_at - period.secs * 1000 * 300;
		const showEndMS = (order.exit_at || order.enter_at) + period.secs * 1000 * 100;
		pairOrders = [drawOrder];
		showKline(selection ?? [showStartMS, showEndMS], exs, order.timeframe);
	}

	function canFocusSignal(record: SignalRecord) {
		const time = signalBarTime(record);
		return Boolean(time && exsMap?.[record.symbol] && /^\d+[smhdw]$/.test(record.timeframe));
	}

	function focusSignal(record: SignalRecord) {
		const exs = exsMap?.[record.symbol];
		const time = signalBarTime(record);
		if (!exs || time === undefined) return;
		const step = makePeriod(record.timeframe).secs * 1000;
		if (!(step > 0)) return;
		drawOrder = null;
		clickOrder = 0;
		pairOrders = [];
		focusTime = time;
		showKline([Math.max(1, time - 60 * step), time + 61 * step], exs, record.timeframe);
	}

	async function drawChartOrders(startMS: number, endMS: number) {
		if (!drawOrder || !kc) return;
		const chart = kc.getChart();
		if (!chart) return;
		const request = ++chartOrderRequest;
		if (drawMultiple) {
			// load orders for specified range
			const rsp = await getApi('/dev/bt_orders', {
				task_id: id,
				limit: 1000,
				symbol: drawOrder.symbol,
				start_ms: startMS,
				end_ms: endMS
			});
			if (request !== chartOrderRequest) return;
			if (rsp.code != 200) {
				alerts.error(rsp.msg || m.bt_load_failed());
				return;
			}
			pairOrders = rsp.items;
		}
		renderChartOrders(chart);
	}

	// 绘制筛选后的订单，颜色取自主题令牌：多单入场主色、空单入场警告色，出场用信息色与中性色
	function renderChartOrders(chart: NonNullable<ReturnType<Chart['getChart']>>) {
		const palette = chartPalette();
		ordersDrawn = true;
		pairOrders.forEach((td) => {
			const color = td.short ? palette.warning : palette.primary;
			const exitColor = td.short ? palette.neutral : palette.info;
			const inAction = `${td.short ? m.open_short() : m.open_long()}`;
			const outAction = `${td.short ? m.close_short() : m.close_long()}`;
			const isActive = td.id === drawOrder?.id;
			const enterMS = getFirstValid([td.enter?.update_at, td.enter?.create_at, td.enter_at]);

			const inText = `${inAction} ${td.enter_tag} ${leverageText(td.leverage)}
${td.strategy}
${m.order()}: ${td.enter?.order_id}
${m.entry()}: ${fmtDateStr(enterMS, undefined, $displayTimezone)}
${m.price()}: ${td.enter?.average?.toFixed(5)}
${m.amount()}: ${td.enter?.amount.toFixed(6)}
${m.cost()}: ${td.quote_cost?.toFixed(2)}`;

			const points = [
				{
					timestamp: enterMS,
					value: getFirstValid([td.enter?.average, td.enter?.price, td.init_price])
				}
			];

			if (td.exit && td.exit.filled) {
				const exitMS = getFirstValid([td.exit?.update_at, td.exit?.create_at, td.exit_at]);
				const outText = `${outAction} ${td.exit_tag} ${leverageText(td.leverage)}
${td.strategy}
${m.order()}: ${td.exit?.order_id}
${m.exit()}: ${fmtDateStr(exitMS, undefined, $displayTimezone)}
${m.price()}: ${td.exit?.average?.toFixed(5)}
${m.amount()}: ${td.exit?.amount?.toFixed(6)}
${m.profit()}: ${(td.profit_rate * 100).toFixed(1)}% ${td.profit.toFixed(5)}
${m.holding()}: ${fmtDuration((td.exit_at - td.enter_at) / 1000)}`;

				points.push({
					timestamp: exitMS,
					value: getFirstValid([td.exit?.average, td.exit?.price, td.init_price])
				});

				chart.createOverlay({
					name: 'trade',
					groupId: TRADE_GROUP,
					points,
					extendData: {
						line_color: color,
						in_color: color,
						in_text: inText,
						out_color: exitColor,
						out_text: outText,
						out_pnl_line: 6,
						out_pnl: td.profit,
						active: isActive
					} as TradeInfo
				} as OverlayCreate);
				return;
			}
			if (!isActive) return;

			chart.createOverlay({
				name: 'note',
				groupId: TRADE_GROUP,
				points,
				extendData: {
					line_color: color,
					in_color: color,
					in_text: inText
				} as TradeInfo
			} as OverlayCreate);
		});
	}

	function onOrderDetail(order: InOutOrder) {
		detailOrder = order;
		showOrderModal = true;
		if (signalAvailable === undefined && !checkingSignals) {
			checkingSignals = true;
			void backtestSignals({ task_id: id }, undefined, 1)
				.then((page) => {
					signalAvailable = page.available;
				})
				.catch(() => {})
				.finally(() => {
					checkingSignals = false;
				});
		}
	}

	function formatPercent(num: number | null | undefined, decimals = 1) {
		return fmtPct(num, decimals, { percent: true });
	}

	const annualReasons: Record<string, () => string> = {
		no_observations: m.research_annual_reason_no_observations,
		too_short: m.research_annual_reason_too_short,
		total_loss: m.research_annual_reason_total_loss,
		no_annual_days: m.research_annual_reason_no_annual_days,
		overflow: m.research_annual_reason_overflow
	};

	function formatDuration(ms: number) {
		const hours = Math.floor(ms / (3600 * 1000));
		const minutes = Math.floor((ms % (3600 * 1000)) / (60 * 1000));
		if (hours > 0) {
			return `${hours}h${minutes}m`;
		}
		return `${minutes}m`;
	}

	const klineLoad = storeDerived(kcCtx, ($ctx) => $ctx.klineLoaded);
	$effect(() => {
		const current = signalWindow;
		if (!current) return;
		const enabled = activeTab === 'analysis' && showFills && !!drawOrder;
		if (enabled)
			void drawChartOrders(
				current.bars[0].timestamp,
				current.bars[current.bars.length - 1].timestamp
			);
		return () => {
			chartOrderRequest++;
			ordersDrawn = false;
			current.chart.removeOverlay({ groupId: TRADE_GROUP });
		};
	});

	// 主题切换后订单标记按新令牌重画（不重新请求订单）
	$effect(() => {
		if (!browser) return;
		const watch = new MutationObserver(() => {
			chartPalette(true);
			const current = untrack(() => signalWindow);
			if (!current || !ordersDrawn) return;
			current.chart.removeOverlay({ groupId: TRADE_GROUP });
			renderChartOrders(current.chart);
		});
		watch.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
		return () => watch.disconnect();
	});

	klineLoad.subscribe(() => {
		const chart = kc?.getChart();
		if (!chart) return;

		chart.removeOverlay({ groupId: TRADE_GROUP });
		ordersDrawn = false;
		const klineDatas = chart.getDataList();
		const tfMSecs = $kcSave.period.secs * 1000;
		signalWindow =
			klineDatas.length && tfMSecs > 0
				? {
						chart,
						bars: [...klineDatas],
						symbol: $kcSave.symbol.ticker,
						timeframe: $kcSave.period.timeframe,
						step: tfMSecs
					}
				: null;
		if (!klineDatas.length) return;

		if (focusTime !== undefined) {
			const rightEdge = Math.min(
				focusTime + 30 * tfMSecs,
				klineDatas[klineDatas.length - 1].timestamp
			);
			focusTime = undefined;
			chart.resize();
			chart.scrollToTimestamp(rightEdge, 0);
		}

		if (!drawOrder || !pairOrders.length) return;

		// 计算缩放比例
		const range = chart.getVisibleRange();
		const showStartMS = drawOrder.enter_at - tfMSecs * 20;
		const showEndMS = drawOrder.exit_at + tfMSecs * 20;
		const showBarNum = Math.ceil((showEndMS - showStartMS) / tfMSecs);
		const scale = (range.to - range.from) / showBarNum;

		// 执行缩放和定位
		chart.scrollToTimestamp(showEndMS, 0);
		setTimeout(() => {
			chart.zoomAtTimestamp(scale, showEndMS, 0);
		}, 10);
	});

	interface GroupData {
		title: string;
		orderNum: number;
		winCount: number;
		profitSum: number;
		costSum: number;
		sharpe: number;
		sortino: number;
		ulcerIndex?: number | null;
		ulcerPerformanceIndex?: number | null;
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
		[key: string]: any;
	}

	function handlePageChange(newPage: number) {
		currentPage = newPage;
		loadOrders();
	}

	function handlePageSizeChange(newSize: number) {
		pageSize = newSize;
		filterOrders();
	}

	// 处理排序变化
	function handleSort(field: string) {
		if (sortField === field) {
			// 切换排序顺序
			sortOrder = sortOrder === 'asc' ? 'desc' : 'asc';
		} else {
			// 新字段，默认降序
			sortField = field;
			sortOrder = 'desc';
		}
		loadOrders();
	}

	function resetOrderFilters() {
		symbol = '';
		strategy = '';
		enterTag = '';
		exitTag = '';
		startDate = '';
		endDate = '';
		sortField = '';
		sortOrder = 'asc';
		selectWindow(null);
	}

	function onTabKey(event: KeyboardEvent, current: string) {
		const step = event.key === 'ArrowRight' ? 1 : event.key === 'ArrowLeft' ? -1 : 0;
		if (!step) return;
		event.preventDefault();
		const idx = navItems.findIndex((item) => item.id === current);
		const next = navItems[(idx + step + navItems.length) % navItems.length];
		if (!next) return;
		setActiveTab(next.id);
		document.getElementById(`bt-tab-${next.id}`)?.focus();
	}

	function orderProfitRate(order: InOutOrder) {
		const cost = (order.enter?.filled || 0) * (order.enter?.average || 1);
		return cost ? (order.profit * 100) / cost : null;
	}

	// 页签：概览 / 订单 / 订单分析 / 收益分析 / 配置与来源 / 策略代码 / 运行日志，按结果实际包含的内容出现
	let navItems = $derived.by(() => {
		const items: { id: string; label: string }[] = [];
		if ((unified || invalidUnified) && !detail) {
			return [
				{ id: 'overview', label: m.overview() },
				{ id: 'config', label: m.bt_tab_config() },
				{ id: 'logs', label: m.bt_logs() }
			];
		}

		if (task?.status == 3) {
			if (detail) {
				items.push(
					{ id: 'overview', label: m.overview() },
					{ id: 'orders', label: m.orders() },
					{ id: 'analysis', label: m.bt_analysis() },
					{ id: 'assets', label: m.bt_tab_returns() }
				);
			}

			items.push({ id: 'config', label: m.bt_tab_config() });

			if (detail) items.push({ id: 'strat_code', label: m.bt_strat_code() });
		}

		items.push({ id: 'logs', label: m.bt_logs() });
		return items;
	});

	const statusBadge = $derived.by(() => {
		switch (lifecycle) {
			case 1:
				return { label: m.pending(), tone: 'badge-ghost' };
			case 2:
				return { label: m.running(), tone: 'badge-soft badge-info' };
			case 3:
				return { label: m.bt_completed(), tone: 'badge-soft badge-success' };
			case 4:
				return { label: m.bt_failed(), tone: 'badge-soft badge-error' };
			case cancelled:
				return { label: m.bt_cancelled(), tone: 'badge-ghost' };
			case 6:
				return { label: m.task_interrupted(), tone: 'badge-soft badge-warning' };
			default:
				return null;
		}
	});

	// 标题：只放策略名（多策略显示 +N），区间与周期/币对放在 meta
	const strategyNames = $derived((task?.strats || '').split(',').filter(Boolean));
	const pageTitle = $derived.by(() => {
		if (!task) return `${m.bt_report()} #${id}`;
		const names = strategyNames;
		return names.length > 1
			? `${names[0]} +${names.length - 1}`
			: names[0] || `${m.bt_report()} #${id}`;
	});
	const rangeText = $derived(
		bounds[0] > 0 && bounds[1] > bounds[0]
			? `${fmtDateStr(bounds[0], 'YYYY-MM-DD', 'UTC')} – ${fmtDateStr(bounds[1], 'YYYY-MM-DD', 'UTC')} (UTC)`
			: ''
	);
	const pairsText = $derived.by(() => {
		const list = (task?.pairs || '').split(',').filter(Boolean);
		if (!list.length) return '-';
		return list.length > 3 ? `${list.slice(0, 3).join(', ')} +${list.length - 3}` : list.join(', ');
	});

	const groupLabels = $derived({
		pairs: m.stat_by_pairs(),
		dates: m.stat_by_dates(),
		profits: m.stat_by_profits(),
		enters: m.stat_by_enters(),
		exits: m.stat_by_exits()
	});
	const groupTitle = $derived(
		{
			pairs: m.symbol(),
			dates: m.date(),
			profits: m.profit_range(),
			enters: m.enter_tag(),
			exits: m.exit_tag()
		}[activeGroupTab]
	);
	const groupHasRisk = $derived(activeGroupTab !== 'dates' && activeGroupTab !== 'profits');
	const activeGroups = $derived(
		({
			pairs: detail?.pairGrps,
			dates: detail?.dateGrps,
			profits: detail?.profitGrps,
			enters: detail?.enterGrps,
			exits: detail?.exitGrps
		}[activeGroupTab] ?? []) as GroupData[]
	);

	function strategyCurrency(block: unknown) {
		const currency = (block as { currency?: unknown } | null | undefined)?.currency;
		return typeof currency === 'string' ? currency : '';
	}

	function exitTagHint(tag: string) {
		if (tag === 'bot_stop') return m.ux19_exit_bot_stop();
		if (tag === 'liquidation') return m.ux19_exit_liquidation();
		return undefined;
	}

	// 组织次要统计信息的数据，返回最大3列的二维数组
	function getInfoColumns() {
		if (!detail || !task) return [];
		return [
			[
				{ label: m.strategy(), value: task?.strats || '-' },
				{ label: m.time_period(), value: task?.periods || '-' },
				{
					label: `${m.start_time()} (${$displayTimezone})`,
					value: fmtDateStr(detail.startMS, undefined, $displayTimezone),
					value_tip: $displayTimezone
				},
				{
					label: `${m.end_time()} (${$displayTimezone})`,
					value: fmtDateStr(detail.endMS, undefined, $displayTimezone),
					value_tip: $displayTimezone
				}
			],
			[
				{
					label: m.total_invest(),
					value: task?.walletAmount
						? formatNumber(task.walletAmount)
						: detail.returnUnavailable
							? m.return_unavailable_investment()
							: formatNumber(detail.totalInvest)
				},
				{ label: m.final_balance(), value: formatNumber(detail.finBalance) },
				{ label: m.total_withdraw(), value: formatNumber(detail.finWithdraw) },
				{
					label: m.tot_fee(),
					value: `${formatNumber(detail.totFee)}${detail.totProfit > 0 ? ` (${formatPercent((detail.totFee / detail.totProfit) * 100)})` : ''}`
				}
			],
			[
				{ label: m.bar_num(), value: detail.barNum.toString() },
				{ label: m.symbol(), value: task?.pairs ? showPairs(task.pairs) : '-' },
				{ label: m.max_open_orders(), value: detail.maxOpenOrders.toString() }
			]
		];
	}

	function setActiveTab(tab: string) {
		activeTab = tab;
		if (activeTab === 'orders') {
			loadOrders();
		} else if (activeTab === 'config') {
			loadConfig();
		} else if (activeTab === 'logs') {
			loadLogs(true);
		} else if (activeTab === 'strat_code') {
			loadStratTree();
		} else if (activeTab === 'analysis') {
			loadOrders().then(() => {
				if (activeTab !== 'analysis') return;
				if (orders.length > 0) {
					onOrderAnalysis(orders[0]);
				} else if (selection) {
					showKline(selection);
				}
			});
			setTimeout(() => {
				kc?.getChart()?.resize();
			}, 100);
		}
	}
</script>

<svelte:head><title>{m.bt_report()} #{id} · Banbot</title></svelte:head>

{#snippet runInfoPanel(collapsed = false)}
	{#if runInfo}
		{#snippet runInfoBody(info: NonNullable<typeof runInfo>)}
			<div class="flex flex-col gap-3 {collapsed ? 'p-3' : 'bb-panel-body'}">
				<dl class="info-grid">
					<div>
						<dt>{m.research_binary_version()}</dt>
						<dd>{showResearchValue(info.inputs.binaryVersion)}</dd>
					</div>
					<div>
						<dt>{m.bt_strategy_version()}</dt>
						<dd>{showResearchValue(info.inputs.strategyVersion)}</dd>
					</div>
					<div>
						<dt>{m.time_range()}</dt>
						<dd>{bounds[0] ? selectedDate(bounds[0]) + ' – ' + selectedDate(bounds[1]) : '-'}</dd>
					</div>
					<div>
						<dt>{m.bt_data_source()}</dt>
						<dd>{showResearchValue(info.inputs.dataSource)}</dd>
					</div>
					<div>
						<dt>{m.research_runtime()}</dt>
						<dd>{info.durationMS == null ? '-' : formatDuration(info.durationMS)}</dd>
					</div>
					<div>
						<dt>{m.tot_fee()}</dt>
						<dd>{info.totalFee == null ? '-' : formatNumber(info.totalFee)}</dd>
					</div>
					<div>
						<dt>{m.bt_costs()}</dt>
						<dd>{showResearchValue(info.inputs.fees)}</dd>
					</div>
					<div>
						<dt>{m.live_config_display_timezone()}</dt>
						<dd>{showResearchValue(info.inputs.displayTimezone)}</dd>
					</div>
					<div class="wide">
						<dt>{m.research_config_hash()}</dt>
						<dd class="font-mono text-xs">{showResearchValue(info.inputs.configFingerprint)}</dd>
					</div>
					<div class="wide">
						<dt>{m.research_input_hash()}</dt>
						<dd class="font-mono text-xs">{showResearchValue(info.inputs.inputFingerprint)}</dd>
					</div>
				</dl>
				<div class="border-t border-base-300 pt-3"><RunProvenance source={resultSource} /></div>
			</div>
		{/snippet}
		{#if collapsed}
			<Disclosure
				title={m.bt_run_info_summary()}
				hint={m.research_input_scope()}
				variant="panel"
				storageKey="bt-item-runinfo"
			>
				{@render runInfoBody(runInfo)}
			</Disclosure>
		{:else}
			<section class="bb-panel" aria-label={m.research_run_info()}>
				<div class="bb-panel-head">
					<h2 class="bb-panel-title">{m.research_run_info()}</h2>
					<Tip text={m.research_input_scope()} />
				</div>
				{@render runInfoBody(runInfo)}
			</section>
		{/if}
	{/if}
{/snippet}

{#snippet sortTh(field: string, label: string, numeric = false)}
	<th
		class:num={numeric}
		aria-sort={sortField === field ? (sortOrder === 'asc' ? 'ascending' : 'descending') : undefined}
	>
		<button
			class="sort-btn"
			class:is-sorted={sortField === field}
			title={m.bt_sort_by({ field: label })}
			onclick={() => handleSort(field)}
		>
			{label}
			<Icon
				name={sortField === field ? 'chevron-down' : 'chevron-updown'}
				class="size-3 shrink-0 {sortField === field && sortOrder === 'asc' ? 'rotate-180' : ''}"
			/>
		</button>
	</th>
{/snippet}

{#snippet orderStatus()}
	{#if loadingOrders}
		<p class="bb-muted flex items-center gap-2 px-4 py-3 text-[0.8125rem]" role="status">
			<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
		</p>
	{:else if orderError}
		<p role="alert" class="px-4 py-3 text-[0.8125rem] text-error">{orderError}</p>
	{:else if !orders.length}
		<p role="status" class="bb-muted px-4 py-6 text-center text-[0.8125rem]">{m.no_data()}</p>
	{/if}
{/snippet}

{#snippet skeleton()}
	<div class="flex flex-col gap-4" role="status" aria-label={m.loading()}>
		<div class="skeleton h-[4.5rem] w-full"></div>
		<div class="skeleton h-56 w-full"></div>
		<div class="skeleton h-4 w-1/2"></div>
		<div class="skeleton h-4 w-1/3"></div>
	</div>
{/snippet}

{#if optimization && trial}
	{#key `${optimization}:${trial}`}<TrialReport {optimization} {trial} />{/key}
{:else}
	<div class="bb-page">
		<PageHeader
			title={pageTitle}
			compact
			backHref={localizeHref('/backtest')}
			backLabel={m.backtest_history()}
		>
			{#snippet meta()}
				{#if statusBadge}<span class="badge badge-sm {statusBadge.tone}">{statusBadge.label}</span
					>{/if}
				{#if task}
					<span
						class="bb-muted max-w-full truncate text-[0.8125rem] tabular-nums"
						title={[`#${id}`, rangeText, task.periods, task.pairs ? showPairs(task.pairs) : '']
							.filter(Boolean)
							.join(' · ')}
						>#{id}{rangeText ? ` · ${rangeText}` : ''} · {task.periods || '-'} · {pairsText}</span
					>
				{/if}
			{/snippet}
			{#snippet actions()}
				{#if isActive(lifecycle)}
					<button
						class="btn btn-sm btn-outline btn-error"
						disabled={cancelling}
						onclick={cancelTask}>{m.bt_cancel_task()}</button
					>
				{/if}
				{#if lifecycle}
					<a class="btn btn-sm" href={localizeHref(`/backtest/new?from=${encodeURIComponent(id)}`)}>
						<Icon name="doc-copy" class="size-4" />{m.bt_copy_config()}
					</a>
				{/if}
				{#if researchTaskID(id)}
					<div class="dropdown dropdown-end">
						<button
							type="button"
							class="btn btn-sm btn-ghost"
							tabindex="0"
							aria-label={m.bt_more_actions()}
							title={m.bt_more_actions()}
						>
							<Icon name="horz3" class="size-4" />
						</button>
						<ul
							class="menu dropdown-content z-[var(--bb-z-dropdown)] mt-1 w-48 rounded-box border border-base-300 bg-base-100 p-1 shadow-lg"
						>
							<li>
								<a href={localizeHref(`${resolve('/(dev)/tasks')}?id=${id}`)}>{m.task_id()} #{id}</a
								>
							</li>
							{#if lifecycle === 3}
								<li>
									<a href={localizeHref(`${resolve('/(dev)/optimize')}?${backtestDraftSearch(id)}`)}
										>{m.research_optimize_draft()}</a
									>
								</li>
							{/if}
						</ul>
					</div>
				{/if}
				{#if researchTaskID(id) && lifecycle === 3}
					<a
						class="btn btn-sm btn-primary"
						class:hidden={detail?.barNum === 0}
						href={localizeHref(paperDeployHref(id))}
					>
						{m.research_paper_preview()}<Icon name="arrow-right" class="size-4" />
					</a>
				{/if}
			{/snippet}
			{#if lifecycle && lifecycle !== cancelled && !statusError}
				<div class="tabs tabs-border flex-nowrap overflow-x-auto" role="tablist" use:tabKeys>
					{#each navItems as item (item.id)}
						<button
							role="tab"
							id={`bt-tab-${item.id}`}
							class="tab whitespace-nowrap"
							class:tab-active={activeTab === item.id}
							aria-selected={activeTab === item.id}
							tabindex={activeTab === item.id ? 0 : -1}
							onkeydown={(event) => onTabKey(event, item.id)}
							onclick={() => setActiveTab(item.id)}>{item.label}</button
						>
					{/each}
				</div>
			{/if}
		</PageHeader>

		{#if statusError}
			<div class="bb-panel">
				<EmptyState
					tone="error"
					icon="alert"
					title={m.bt_status_failed()}
					description={`${statusError} ${m.bt_backend_hint()}`}
				>
					<button class="btn btn-sm" onclick={() => refreshStatus(true)}>{m.palette_retry()}</button
					>
					<a class="btn btn-sm btn-ghost" href={localizeHref('/backtest')}>{m.backtest_history()}</a
					>
				</EmptyState>
			</div>
		{:else if lifecycle === cancelled}
			<div class="bb-panel" role="status">
				<EmptyState icon="x" title={m.bt_cancelled()} description={m.bt_cancelled_desc()}>
					<a class="btn btn-sm" href={localizeHref(`/backtest/new?from=${encodeURIComponent(id)}`)}
						>{m.bt_copy_config()}</a
					>
				</EmptyState>
			</div>
		{:else if !lifecycle}
			{@render skeleton()}
		{:else}
			{#if selection && activeTab !== 'overview'}
				<div
					class="flex flex-wrap items-center gap-x-3 gap-y-1 rounded-md border border-base-300 bg-base-200 px-3 py-1.5 text-[0.8125rem]"
				>
					<Icon name="clock" class="size-4 shrink-0 bb-muted" />
					<span class="bb-muted">{m.research_selection()}</span>
					<span class="font-medium tabular-nums"
						>{selectedDate(selection[0])} – {selectedDate(selection[1])}</span
					>
					<button class="btn btn-xs btn-ghost" onclick={() => setActiveTab('overview')}
						>{m.bt_adjust_in_overview()}</button
					>
					<button class="btn btn-xs btn-ghost ml-auto" onclick={() => selectWindow(null)}
						><Icon name="x" class="size-3.5" />{m.reset()}</button
					>
				</div>
			{/if}
			{#if lifecycle === 4 && !detail && !unified && !invalidUnified && !loadingDetail}
				<p
					class="flex items-start gap-2 rounded-md border border-error/40 bg-error/10 px-3 py-2 text-[0.8125rem]"
					role="status"
				>
					<Icon name="alert" class="mt-0.5 size-4 shrink-0 text-error" />{m.bt_no_result_desc()}
					<button class="btn btn-xs ml-auto" type="button" onclick={() => setActiveTab('logs')}
						>{m.bt_view_logs()}</button
					>
				</p>
			{/if}

			<!-- K 线图区域：始终挂载，只在订单分析页签显示 -->
			<section
				class="bb-panel h-[clamp(24rem,60vh,48rem)] flex flex-col overflow-hidden"
				class:hidden={activeTab !== 'analysis'}
			>
				<div
					class="flex min-h-10 shrink-0 flex-wrap items-center justify-between gap-x-4 gap-y-1 border-b border-base-300 px-3 py-1.5"
				>
					{#if activeTab === 'analysis'}
						<SignalLayers
							taskID={id}
							window={signalWindow}
							bind:signals={showSignals}
							bind:fills={showFills}
						/>
					{/if}
					<label class="ml-auto inline-flex cursor-pointer items-center gap-2 text-xs">
						<input
							type="checkbox"
							class="toggle toggle-xs toggle-primary"
							title={m.draw_multi_orders()}
							bind:checked={drawMultiple}
							onchange={() => {
								if (drawOrder) onOrderAnalysis(drawOrder);
							}}
						/>
						{m.draw_multi_orders()}
					</label>
				</div>
				<Chart class="min-h-0 overflow-hidden" bind:this={kc} ctx={kcCtx} save={kcSave} />
				<div class="shrink-0 border-t border-base-300 px-3 py-2">
					<RangeSlider
						data={odNums}
						bind:start={timeRange.start}
						bind:end={timeRange.end}
						change={changeTimeRange}
					/>
				</div>
			</section>

			{#if loadingDetail}
				{@render skeleton()}
			{:else if activeTab === 'overview' && unified}
				<UnifiedReport report={unified} />
				{@render runInfoPanel()}
			{:else if activeTab === 'overview' && invalidUnified}
				<div
					role="alert"
					class="flex items-start gap-2 rounded-md border border-error/40 bg-error/10 px-3 py-2 text-[0.8125rem] text-error"
				>
					<Icon name="alert" class="mt-0.5 size-4 shrink-0" />{m.result_invalid_report()}
				</div>
				<Panel title={m.result_raw_json()} flush>
					<pre class="max-h-[60vh] overflow-auto p-4 text-xs">{JSON.stringify(
							invalidUnified,
							null,
							2
						)}</pre>
				</Panel>
				{@render runInfoPanel()}
			{:else if activeTab === 'overview' && detail}
				{#if task?.status == 3}
					{@const annual = annualReturnView(detail)}
					{@const metricRows = metricExportRows({
						initial_equity:
							task?.walletAmount || (detail.returnUnavailable ? null : detail.totalInvest),
						final_balance: detail.finBalance,
						total_withdrawn: detail.finWithdraw,
						total_profit: detail.totProfit,
						total_return_pct: detail.returnUnavailable ? null : detail.totProfitPct,
						annualized_return_pct: annual.status === 'ready' ? annual.pct : null,
						annualized_return_days: annual.status === 'old' ? null : annual.days,
						win_rate_pct: detail.winRatePct,
						order_count: detail.orderNum,
						max_open_orders: detail.maxOpenOrders,
						bar_count: detail.barNum,
						max_drawdown_pct: detail.maxDrawDownPct,
						max_drawdown_amount: detail.maxDrawDownVal,
						sampled_max_drawdown_pct: detail.showDrawDownPct,
						sampled_max_drawdown_amount: detail.showDrawDownVal,
						steady_score: detail.steadyScore ?? null,
						sharpe: detail.sharpeRatio,
						sortino: detail.sortinoRatio,
						ulcer_index_pct: detail.ulcerIndex,
						total_fee: detail.totFee
					})}
					{@const distortions = distortionWarnings(detail.distortionWarnings)}
					{@const cur = strategyCurrency(detail.strategyEquity)}
					{@const money = (value: number, digits = 2) =>
						`${formatNumber(value, digits)}${cur ? ` ${cur}` : ''}`}
					{#if detail.barNum === 0}
						<Notice tone="error" title={m.ux19_no_bars_title()}>
							<p>{m.ux19_no_bars_desc()}</p>
							{#snippet actions()}
								<a class="btn btn-xs" href={localizeHref('/data')}>{m.ux19_open_data()}</a>
								<button class="btn btn-xs" onclick={() => setActiveTab('logs')}
									>{m.ux19_open_logs()}</button
								>
							{/snippet}
						</Notice>
					{:else if detail.orderNum === 0}
						<Notice tone="warn" title={m.ux19_no_orders_title()}>
							<p>{m.ux19_no_orders_desc()}</p>
						</Notice>
					{/if}
					{#if distortions.length}<DistortionWarnings warnings={distortions} />{/if}

					{#if detail.barNum !== 0}
						<div class="bb-kpis kpi-grid">
							<Kpi
								label={m.profit_rate()}
								hint={m.ux19_hint_profit_rate()}
								value={detail.returnUnavailable ? '-' : formatPercent(detail.totProfitPct, 1)}
								trend={detail.returnUnavailable ? undefined : detail.totProfitPct}
								sub={detail.returnUnavailable
									? m.return_unavailable_investment()
									: `${m.tot_profit()} ${money(detail.totProfit)}`}
							/>
							<Kpi
								label={m.annualized_return()}
								hint={m.ux19_hint_annual()}
								value={annual.status === 'ready' ? formatPercent(annual.pct, 1) : '-'}
								trend={annual.status === 'ready' ? annual.pct : undefined}
								sub={annual.status === 'ready'
									? annual.days < 365
										? m.ux19_annual_short({ days: annual.days })
										: m.research_return_annual_obs({ days: annual.days })
									: annual.status === 'unavailable'
										? (annualReasons[annual.reason] ?? m.research_annual_reason_unknown)()
										: undefined}
							/>
							<Kpi
								label={m.steady_score()}
								value={detail.steadyScore == null ? '--' : detail.steadyScore.toFixed(3)}
								hint={m.steady_score_hint()}
							/>
							<Kpi
								label={m.sharpe_sortino()}
								hint={m.ux19_hint_sharpe()}
								value={`${formatNumber(detail.sharpeRatio, 2)} / ${formatNumber(detail.sortinoRatio, 2)}`}
							/>
							<Kpi
								label={m.max_drawdown()}
								value={formatPercent(detail.showDrawDownPct)}
								tone="danger"
								hint={m.ux19_hint_drawdown()}
								sub={money(detail.showDrawDownVal)}
							/>
							<Kpi
								label={m.win_rate()}
								hint={m.ux19_hint_win_rate()}
								value={formatPercent(detail.winRatePct)}
								sub={`${m.order_num()} ${detail.orderNum}`}
							/>
							<Kpi
								label={m.tot_fee()}
								value={money(detail.totFee)}
								sub={detail.totProfit > 0
									? m.ux19_fee_of_profit({
											pct: formatPercent((detail.totFee / detail.totProfit) * 100)
										})
									: undefined}
								hint={m.bt_fee_share_hint()}
							/>
							<Kpi
								label={m.init_amount()}
								value={money(task?.walletAmount || 0, 0)}
								sub={[
									leverageText(task?.leverage) && `${m.leverage()} ${leverageText(task?.leverage)}`,
									task?.stakeAmount && `${m.stake_amt()} ${formatNumber(task.stakeAmount, 0)}`
								]
									.filter(Boolean)
									.join(' · ') || undefined}
							/>
							<Kpi
								label={m.ulcer_index()}
								hint={m.ux19_hint_ulcer()}
								value={riskMetric(detail.ulcerIndex, '%')}
							/>
						</div>
					{/if}

					{#if detail.fxUnavailable?.length}
						<Notice tone="warn" compact>
							{m.mm_fx_unavailable_day({ currencies: detail.fxUnavailable.join(', ') })}
						</Notice>
					{/if}

					<Panel
						title={cur ? `${m.bt_assets()} (${cur})` : m.bt_assets()}
						class={detail.barNum === 0 ? 'hidden' : ''}
					>
						{#snippet actions()}
							{#if equity.length >= 2 && bounds[1] > bounds[0]}
								<form class="bb-toolbar" onsubmit={applyWindow}>
									<DateTimeInput
										class="input input-sm w-44"
										step="1"
										bind:value={windowStart}
										required
										aria-label={`${m.research_start()} (${$displayTimezone})`}
										title={`${m.research_start()} (${$displayTimezone})`}
									/>
									<span class="bb-subtle text-xs" aria-hidden="true">–</span>
									<DateTimeInput
										class="input input-sm w-44"
										step="1"
										bind:value={windowEnd}
										required
										aria-label={`${m.research_end()} (${$displayTimezone})`}
										title={`${m.research_end()} (${$displayTimezone})`}
									/>
									<button class="btn btn-sm">{m.bt_apply_window()}</button>
									{#if selection}<button
											class="btn btn-sm btn-ghost"
											type="button"
											onclick={() => selectWindow(null)}>{m.reset()}</button
										>{/if}
								</form>
							{/if}
						{/snippet}
						{#if equity.length >= 2 && bounds[1] > bounds[0]}
							<div class="flex min-w-0 flex-col gap-3">
								{#if windowError}<p class="text-xs text-error" role="alert">
										{m.invalid_input_time()}
									</p>{/if}
								<ResearchChart
									label={m.bt_assets()}
									lines={[{ label: m.bt_assets(), points: equity }]}
									height={280}
									{bounds}
									{selection}
									select={selectWindow}
								/>
								<div class="flex min-w-0 flex-col gap-2 border-t border-base-300 pt-3">
									<ResearchChart
										label={m.research_drawdown()}
										lines={[{ label: m.research_drawdown(), points: drawdownPoints(equity) }]}
										height={140}
										format="percent"
										{bounds}
										{selection}
										select={selectWindow}
									/>
								</div>
							</div>
						{:else}
							<div class="flex flex-wrap items-center gap-3 text-[0.8125rem]">
								<p class="bb-muted" role="status">{m.research_curve_missing()}</p>
								<button class="btn btn-xs" onclick={() => setActiveTab('assets')}
									>{m.research_original_assets()}</button
								>
							</div>
						{/if}
					</Panel>

					<Panel title={m.bt_summary()}>
						{#snippet actions()}
							<ReportDownload filename={`backtest-${id}-metrics`} rows={metricRows} />
						{/snippet}
						<div class="grid gap-x-10 gap-y-3 md:grid-cols-2 xl:grid-cols-3">
							{#each getInfoColumns() as column, idx (idx)}
								<dl class="bb-dl content-start">
									{#each column as item (item.label)}
										<dt>{item.label}</dt>
										<dd title={item.value_tip} class="break-words">{item.value}</dd>
									{/each}
								</dl>
							{/each}
						</div>
					</Panel>

					{#if runCard}<RunCardPanel card={runCard} />{/if}

					{#if adviceRun || adviceWarnings(detail?.distortionWarnings).length}
						<AdviceBlock run={adviceRun} warnings={adviceWarnings(detail?.distortionWarnings)} />
					{/if}

					{@render runInfoPanel(true)}

					<Panel title={m.bt_group_stats()} flush>
						{#snippet actions()}
							{#key activeGroupTab}
								{#if groupRows.length}
									<ReportDownload
										filename={`backtest-${id}-groups-${activeGroupTab}`}
										label={m.research_export_groups()}
										rows={groupRows}
									/>
								{/if}
							{/key}
						{/snippet}
						<div class="sticky left-0 border-b border-base-300 px-2">
							<div
								role="tablist"
								use:tabKeys
								class="tabs tabs-border tabs-sm flex-nowrap overflow-x-auto"
							>
								{#each ['pairs', 'dates', 'profits', 'enters', 'exits'] as const as key (key)}
									<button
										role="tab"
										class="tab whitespace-nowrap"
										class:tab-active={activeGroupTab === key}
										aria-selected={activeGroupTab === key}
										onclick={() => (activeGroupTab = key)}>{groupLabels[key]}</button
									>
								{/each}
							</div>
						</div>
						{#if activeGroupTab === 'dates' && runInfo?.inputs?.displayTimezone && runInfo.inputs.displayTimezone !== $displayTimezone}
							<p class="bb-muted px-3 py-1 text-xs">
								{m.bt_date_groups_zone({ zone: String(runInfo.inputs.displayTimezone) })}
							</p>
						{/if}
						{#if activeGroups.length}
							<table class="table table-sm bb-table-sticky-first">
								<thead>
									<tr>
										<th>{groupTitle}</th>
										<th class="num">{m.order_num()}</th>
										<th class="num" title={m.bt_win_rate_hint()}>{m.win_rate()}</th>
										<th class="num">{m.tot_profit()}</th>
										<th class="num" title={m.bt_return_on_cost_hint()}>{m.profit_rate()}</th>
										{#if groupHasRisk}
											<th class="num">{m.sharpe_ratio()} / {m.sortino_ratio()}</th>
											<th class="num">{m.ulcer_index()}</th>
										{/if}
									</tr>
								</thead>
								<tbody>
									{#each activeGroups as group, groupIndex (groupIndex)}
										<tr>
											<td><Trunc text={group.title} max="14rem" /></td>
											<td class="num">{group.orderNum || 0}</td>
											<td class="num"
												>{formatPercent(
													group.orderNum ? (group.winCount * 100) / group.orderNum : NaN
												)}</td
											>
											<td
												class="num"
												class:up={group.profitSum > 0}
												class:down={group.profitSum < 0}>{formatNumber(group.profitSum)}</td
											>
											<td
												class="num"
												class:up={group.profitSum > 0}
												class:down={group.profitSum < 0}
												>{formatPercent(
													group.costSum ? (group.profitSum * 100) / group.costSum : NaN
												)}</td
											>
											{#if groupHasRisk}
												<td class="num"
													>{formatNumber(group.sharpe, 2)} / {formatNumber(group.sortino, 2)}</td
												>
												<td class="num">{riskMetric(group.ulcerIndex, '%')}</td>
											{/if}
										</tr>
									{/each}
								</tbody>
							</table>
						{:else}
							<EmptyState compact title={m.no_data()} />
						{/if}
					</Panel>

					{#if rejectItems.length}
						<Panel title={m.mm_reject_title()} count={rejectItems.length} flush>
							<table class="table table-sm">
								<thead>
									<tr>
										<th>{m.mm_reject_code()}</th>
										<th class="num">{m.mm_reject_count()}</th>
									</tr>
								</thead>
								<tbody>
									{#each rejectItems as item (item.code)}
										<tr>
											<td>{rejectLabel(item.code)} <span class="bb-subtle">{item.code}</span></td>
											<td class="num">{item.count}</td>
										</tr>
									{/each}
								</tbody>
							</table>
						</Panel>
					{/if}
				{/if}
			{:else if activeTab === 'assets'}
				{#if equity.length >= 2 && bounds[1] > bounds[0]}
					<Panel title={m.research_benchmark()}>
						<div class="flex min-w-0 flex-col gap-3">
							<BenchmarkControl taskID={id} update={(value) => (benchmark = value)} />
							{#if benchmark}
								<div class="border-t border-base-300 pt-3">
									<ResearchChart
										label={m.research_return()}
										lines={[
											{ label: m.research_return(), points: returnPoints(equity) },
											{
												label: `${m.research_benchmark()} · ${benchmark.symbol}`,
												points: benchmark.points
											}
										]}
										{bounds}
										{selection}
										select={selectWindow}
									/>
								</div>
							{/if}
						</div>
					</Panel>
				{:else}
					<p
						class="bb-muted rounded-md border border-base-300 bg-base-200 px-3 py-2 text-[0.8125rem]"
						role="status"
					>
						{m.research_curve_missing()}
					</p>
				{/if}
				<Panel title={m.se_title()}>
					<StrategyEquity block={detail?.strategyEquity} />
				</Panel>
				<Panel title={m.research_return_stats()}>
					<ReturnAnalytics report={detail} />
				</Panel>
				<Panel title={m.bt_enters()} flush>
					<FramePanel
						path={`/dev/bt_html?task_id=${id}&type=enters&timezone=${encodeURIComponent($displayTimezone)}`}
						title={m.bt_enters()}
					/>
				</Panel>
				<details
					class="bb-panel"
					ontoggle={(event) => (assetsOpen = (event.currentTarget as HTMLDetailsElement).open)}
				>
					<summary class="flex min-h-11 cursor-pointer items-center px-4 text-sm font-semibold"
						>{m.research_original_assets()}</summary
					>
					<FramePanel
						path={`/dev/bt_html?task_id=${id}&type=assets&timezone=${encodeURIComponent($displayTimezone)}`}
						title={m.bt_assets()}
						active={assetsOpen}
						class="overflow-hidden rounded-b-md border-t border-base-300"
					/>
				</details>
			{:else if activeTab === 'config'}
				{@render runInfoPanel()}
				{#if btPath}
					<p class="flex min-w-0 items-center gap-1 text-xs">
						<Trunc text={btPath} mono max="48rem" />
						<CopyButton text={btPath} size="xs" />
					</p>
				{/if}
				<Panel title="config.yml" flush>
					<div class="h-[70vh] min-h-80">
						<CodeMirror bind:this={editor} {theme} readonly={true} class="h-full" />
					</div>
				</Panel>
			{:else if activeTab === 'orders'}
				{#key JSON.stringify( [id, symbol, strategy, enterTag, exitTag, startMS, endMS, startDate, endDate] )}
					<TradeSummary request={loadTradeSummary} />
				{/key}
				<Panel title={m.orders()} count={total} flush>
					{#snippet actions()}
						<ReportDownload
							filename={`backtest-${id}-orders`}
							label={m.research_export_orders()}
							load={loadOrderExport}
						/>
						<ReportDownload
							filename={`backtest-${id}-fill-summary`}
							label={m.research_export_fill_summary()}
							load={() => loadOrderExport(true)}
						/>
					{/snippet}
					<div class="bb-toolbar sticky left-0 border-b border-base-300 px-3 py-2">
						<input
							type="text"
							placeholder={m.symbol()}
							aria-label={m.symbol()}
							class="input input-sm w-32"
							bind:value={symbol}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
						/>
						<input
							type="text"
							placeholder={m.strategy()}
							aria-label={m.strategy()}
							class="input input-sm w-32"
							bind:value={strategy}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
						/>
						<input
							type="text"
							placeholder={m.enter_tag()}
							aria-label={m.enter_tag()}
							class="input input-sm w-28"
							bind:value={enterTag}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
						/>
						<input
							type="text"
							placeholder={m.exit_tag()}
							aria-label={m.exit_tag()}
							class="input input-sm w-28"
							bind:value={exitTag}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
						/>
						<input
							type="date"
							class="input input-sm w-36"
							aria-label={m.start_time()}
							title={m.start_time()}
							bind:value={startDate}
							disabled={!!selection}
							onchange={filterOrders}
						/>
						<span class="bb-subtle text-xs" aria-hidden="true">–</span>
						<input
							type="date"
							class="input input-sm w-36"
							aria-label={m.end_time()}
							title={m.end_time()}
							bind:value={endDate}
							disabled={!!selection}
							onchange={filterOrders}
						/>
						<button
							class="btn btn-sm btn-ghost btn-square"
							aria-label={m.refresh()}
							title={m.refresh()}
							onclick={filterOrders}
						>
							<Icon name="refresh" class="size-4" />
						</button>
						<button class="btn btn-sm btn-ghost" onclick={resetOrderFilters}>{m.reset()}</button>
						<span class="bb-subtle ml-auto text-xs">{m.timezone()}: {$displayTimezone}</span>
					</div>
					{#if orders.length}
						<table class="table table-sm bb-table-sticky-first" class:is-loading={loadingOrders}>
							<thead>
								<tr>
									{@render sortTh('symbol', m.symbol())}
									{@render sortTh('direction', m.direction())}
									{@render sortTh('leverage', m.leverage(), true)}
									{@render sortTh('enter_at', m.enter_at())}
									{@render sortTh('enter_tag', m.enter_tag())}
									{@render sortTh('enter_price', m.enter_price(), true)}
									{@render sortTh('enter_amount', m.enter_amount(), true)}
									{@render sortTh('exit_at', m.exit_at())}
									{@render sortTh('exit_tag', m.exit_tag())}
									{@render sortTh('exit_price', m.exit_price(), true)}
									{@render sortTh('exit_amount', m.exit_amount(), true)}
									{@render sortTh('profit', m.profit(), true)}
									<th scope="col" class="num">{m.profit_rate()}</th>
									<th scope="col" class="text-right">{m.bt_analysis()}</th>
								</tr>
							</thead>
							<tbody>
								{#each orders as order, _i (_i)}
									<tr class="cursor-pointer" onclick={() => onOrderDetail(order)}>
										<td class="whitespace-nowrap font-medium">{order.symbol}</td>
										<td class="whitespace-nowrap">{order.short ? m.short() : m.long()}</td>
										<td class="num">{leverageText(order.leverage) || '-'}</td>
										<td class="whitespace-nowrap"
											>{fmtDateStr(order.enter_at, undefined, $displayTimezone)}</td
										>
										<td><Trunc text={order.enter_tag} max="10rem" /></td>
										<td class="num">{fmtNumber(order.enter?.average || order.enter?.price || 0)}</td
										>
										<td class="num">{fmtNumber(order.enter?.filled || order.enter?.amount || 0)}</td
										>
										<td class="whitespace-nowrap"
											>{fmtDateStr(order.exit_at, undefined, $displayTimezone)}</td
										>
										<td title={exitTagHint(order.exit_tag)}
											><Trunc
												text={order.exit_tag}
												max="10rem"
											/>{#if exitTagHint(order.exit_tag)}<span class="sr-only"
													>{exitTagHint(order.exit_tag)}</span
												>{/if}</td
										>
										<td class="num">{fmtNumber(order.exit?.average || order.exit?.price || 0)}</td>
										<td class="num">{fmtNumber(order.exit?.filled || order.exit?.amount || 0)}</td>
										<td
											class="num font-medium"
											class:up={order.profit > 0}
											class:down={order.profit < 0}>{formatNumber(order.profit)}</td
										>
										<td class="num" class:up={order.profit > 0} class:down={order.profit < 0}
											>{formatPercent(orderProfitRate(order))}</td
										>
										<td class="text-right">
											<button
												class="btn btn-xs btn-ghost btn-square"
												title={m.bt_analysis()}
												aria-label={m.bt_analysis()}
												onclick={(event) => {
													event.stopPropagation();
													focusOrder(order);
												}}
											>
												<Icon name="candles" class="size-4" />
											</button>
										</td>
									</tr>
								{/each}
							</tbody>
						</table>
					{/if}
					{@render orderStatus()}
					<div class="sticky left-0 border-t border-base-300 px-3 py-2 text-[0.8125rem]">
						{@render pagination(
							total,
							pageSize,
							currentPage,
							handlePageChange,
							handlePageSizeChange
						)}
					</div>
				</Panel>
			{:else if activeTab === 'strat_code'}
				<Panel title={m.bt_strat_code()} flush>
					<div
						class="grid h-[70vh] min-h-80 grid-rows-[minmax(0,12rem)_minmax(0,1fr)] md:grid-cols-[16rem_minmax(0,1fr)] md:grid-rows-1"
					>
						<div class="overflow-auto border-b border-base-300 p-3 md:border-r md:border-b-0">
							<TreeView
								tree={$treeData}
								active={treeActive}
								click={onTreeClick}
								treeClass="gap-1"
							/>
						</div>
						<div class="min-h-0 min-w-0">
							<CodeMirror bind:this={editor} {theme} readonly={true} class="h-full" />
						</div>
					</div>
				</Panel>
			{:else if activeTab === 'analysis'}
				<div class="bb-panel px-4 py-1.5">
					<SeriesOverlay
						window={signalWindow}
						sid={signalWindow ? exsMap?.[signalWindow.symbol]?.sid : undefined}
					/>
				</div>
				<SignalTable
					taskID={id}
					focus={focusSignal}
					canFocus={canFocusSignal}
					onAvailability={(value) => (signalAvailable = value)}
				/>
				{#if signalAvailable}
					<div class="flex flex-wrap items-center gap-x-4 gap-y-1">
						<ReportDownload
							filename={`backtest-${id}-fills`}
							label={m.research_export_recorded_fills()}
							load={loadRecordedFillsExport}
						/>
						<p class="bb-subtle text-xs">{m.research_export_recorded_scope()}</p>
					</div>
				{/if}
				<!-- 订单列表区域：点击行在图上定位，右侧按钮看详情 -->
				<Panel title={m.orders()} count={total} flush>
					{#snippet actions()}
						<input
							id="symbol"
							type="text"
							class="input input-sm w-28"
							bind:value={symbol}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
							placeholder={m.symbol()}
							aria-label={m.symbol()}
						/>
						<input
							id="strategy"
							type="text"
							class="input input-sm w-28"
							bind:value={strategy}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
							placeholder={m.strategy()}
							aria-label={m.strategy()}
						/>
						<input
							id="enterTag"
							type="text"
							class="input input-sm w-28"
							bind:value={enterTag}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
							placeholder={m.enter_tag()}
							aria-label={m.enter_tag()}
						/>
						<input
							id="exitTag"
							type="text"
							class="input input-sm w-28"
							bind:value={exitTag}
							onchange={filterOrders}
							onkeydown={(event) => event.key === 'Enter' && filterOrders()}
							placeholder={m.exit_tag()}
							aria-label={m.exit_tag()}
						/>
						<button class="btn btn-sm" onclick={filterOrders}>{m.load_orders()}</button>
					{/snippet}
					{#if orders.length}
						<div class="max-h-[26rem] overflow-y-auto">
							<table class="table table-sm table-pin-rows" class:is-loading={loadingOrders}>
								<thead>
									<tr>
										<th>{m.symbol()}</th>
										<th>{m.direction()}</th>
										<th>{m.strategy()}</th>
										<th>{m.enter_time()} ({$displayTimezone})</th>
										<th>{m.enter_tag()}</th>
										<th class="num">{m.enter_price()}</th>
										<th>{m.exit_tag()}</th>
										<th class="num">{m.profit_rate()}</th>
										<th class="text-right">{m.details()}</th>
									</tr>
								</thead>
								<tbody>
									{#each orders as order, _i (_i)}
										{@const rate = orderProfitRate(order)}
										<tr
											class="cursor-pointer"
											class:is-selected={clickOrder === order.id}
											aria-selected={clickOrder === order.id}
											onclick={() => onOrderAnalysis(order)}
										>
											<td class="whitespace-nowrap font-medium">{order.symbol}</td>
											<td class="whitespace-nowrap"
												>{order.short ? m.short() : m.long()} {leverageText(order.leverage)}</td
											>
											<td><Trunc text={order.strategy} max="12rem" /></td>
											<td class="whitespace-nowrap"
												>{fmtDateStr(order.enter_at, undefined, $displayTimezone)}</td
											>
											<td><Trunc text={order.enter_tag} max="10rem" /></td>
											<td class="num"
												>{fmtNumber(order.enter?.average || order.enter?.price || 0)}</td
											>
											<td title={exitTagHint(order.exit_tag)}
												><Trunc
													text={order.exit_tag}
													max="10rem"
												/>{#if exitTagHint(order.exit_tag)}<span class="sr-only"
														>{exitTagHint(order.exit_tag)}</span
													>{/if}</td
											>
											<td
												class="num font-medium"
												class:up={order.profit > 0}
												class:down={order.profit < 0}>{formatPercent(rate)}</td
											>
											<td class="text-right">
												<button
													class="btn btn-xs btn-ghost"
													onclick={(event) => {
														event.stopPropagation();
														onOrderDetail(order);
													}}>{m.details()}</button
												>
											</td>
										</tr>
									{/each}
								</tbody>
							</table>
						</div>
					{/if}
					{@render orderStatus()}
					<div class="sticky left-0 border-t border-base-300 px-3 py-2 text-[0.8125rem]">
						{@render pagination(
							total,
							pageSize,
							currentPage,
							handlePageChange,
							handlePageSizeChange
						)}
					</div>
				</Panel>
			{:else if activeTab === 'logs'}
				<Panel title={m.bt_logs()} flush>
					{#snippet actions()}
						{#if loadingLogs}<span
								class="loading loading-spinner loading-xs"
								role="status"
								aria-label={m.loading()}
							></span>{/if}
						{#if logs}<CopyButton text={() => logs ?? ''} label={m.copy()} size="xs" />{/if}
						{#if logMore && !logError}
							<button
								class="btn btn-sm"
								type="button"
								disabled={loadingLogs}
								onclick={() => loadLogs()}>{m.load_more()}</button
							>
						{/if}
						{#if isActive(lifecycle) || logError}
							<button
								class="btn btn-sm btn-ghost"
								type="button"
								disabled={loadingLogs}
								onclick={() => loadLogs(true)}
								><Icon name="refresh" class="size-4" />{m.refresh()}</button
							>
						{/if}
					{/snippet}
					<div class="flex min-w-0 flex-col">
						{#if selection}<p class="bb-subtle border-b border-base-300 px-4 py-2 text-xs">
								{m.research_log_window_basis()}
							</p>{/if}
						{#if loadingLogs && !logs}
							<div class="flex flex-col gap-2 p-4" role="status" aria-label={m.loading()}>
								<div class="skeleton h-3 w-3/4"></div>
								<div class="skeleton h-3 w-2/3"></div>
								<div class="skeleton h-3 w-4/5"></div>
							</div>
						{:else if logError}
							<p class="px-4 py-3 text-[0.8125rem] text-error" role="alert">
								{m.research_log_error()}
							</p>
						{:else if logStatus === 'missing'}
							<p class="bb-muted px-4 py-6 text-center text-[0.8125rem]" role="status">
								{m.research_log_missing()}
							</p>
						{:else if logStatus === 'empty'}
							<p class="bb-muted px-4 py-6 text-center text-[0.8125rem]" role="status">
								{m.research_log_empty()}
							</p>
						{:else if selection && !logs && !loadingLogs}
							<p class="bb-muted px-4 py-6 text-center text-[0.8125rem]" role="status">
								{logMore
									? m.research_log_scan_more()
									: datedLogs
										? m.research_log_no_match()
										: m.research_log_no_time()}
							</p>
						{/if}
						{#if logs}
							<pre
								tabindex="0"
								class="max-h-[70vh] overflow-auto whitespace-pre bg-base-200 p-4 font-mono text-xs leading-relaxed">{formatLogTimes(
									logs,
									$displayTimezone
								)}</pre>
						{/if}
					</div>
				</Panel>
				{#if !navItems.some((item) => item.id === 'overview' || item.id === 'config')}
					{@render runInfoPanel()}
				{/if}
			{/if}

			<!-- 订单详情弹窗 -->
			<InOutOrderDetail
				bind:show={showOrderModal}
				order={detailOrder}
				editable={false}
				lifecycleExchange={exsMap?.[detailOrder?.symbol ?? '']?.venue ?? ''}
				recordedSignalsOnly={signalAvailable === true}
				{loadLifecycle}
			/>
		{/if}
	</div>
{/if}

<style>
	/* 8 项 KPI：按断点取能整除的列数，每行排满 */
	.bb-kpis.kpi-grid {
		grid-template-columns: repeat(2, minmax(0, 1fr));
	}
	@media (min-width: 768px) {
		.bb-kpis.kpi-grid {
			grid-template-columns: repeat(4, minmax(0, 1fr));
		}
	}
	@media (min-width: 1536px) {
		.bb-kpis.kpi-grid {
			grid-template-columns: repeat(8, minmax(0, 1fr));
		}
	}

	.info-grid {
		display: grid;
		grid-template-columns: repeat(auto-fill, minmax(11rem, 1fr));
		gap: 0.625rem 1.5rem;
		font-size: 0.8125rem;
		font-variant-numeric: tabular-nums;
	}
	.info-grid > div {
		min-width: 0;
	}
	.info-grid > .wide {
		grid-column: span 2;
	}
	.info-grid dt {
		font-size: 0.75rem;
		color: var(--bb-subtle);
	}
	.info-grid dd {
		overflow-wrap: anywhere;
	}
	@media (max-width: 420px) {
		.info-grid > .wide {
			grid-column: auto;
		}
	}

	.sort-btn {
		display: inline-flex;
		align-items: center;
		gap: 0.25rem;
		font: inherit;
		color: inherit;
		cursor: pointer;
		white-space: nowrap;
	}
	.sort-btn:hover,
	.sort-btn.is-sorted {
		color: var(--color-base-content);
	}
	th.num .sort-btn {
		flex-direction: row-reverse;
	}
	.is-selected > td {
		background: var(--bb-selected);
	}
	.is-loading {
		opacity: 0.6;
		transition: opacity 150ms var(--bb-ease);
	}
</style>
