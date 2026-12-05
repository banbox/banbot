<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { page } from '$app/state';
  import { resolve } from '$app/paths';
  import { browser } from '$app/env';
  import { getContext, onMount } from 'svelte';
  import { getApi } from '$lib/netio';
  import { alerts } from "$lib/stores/alerts";
  import CodeMirror from '$lib/dev/CodeMirror.svelte';
  import Icon from '$lib/Icon.svelte';
  import { oneDark } from '@codemirror/theme-one-dark';
  import type { Extension } from '@codemirror/state';
  import * as m from '$lib/paraglide/messages.js';
  import Chart from '$lib/kline/Chart.svelte';
  import { site } from '$lib/stores/site';
  import { showPairs } from '$lib/dev/common';
  import type { BacktestDetail, BackTestTask, ExSymbol } from '$lib/dev/common';
  import { InOutOrderDetail, type InOutOrder } from '$lib/order';
  import TradeSummary from '$lib/order/TradeSummary.svelte';
  import { simulatedOrderLifecycle } from '$lib/order/lifecycle';
  import { TreeView, type Tree, type Node, buildTree } from '$lib/treeview';
  import { writable } from 'svelte/store';
  import RangeSlider from '$lib/dev/RangeSlider.svelte';
  import { ChartCtx, ChartSave } from '$lib/kline/chart';
  import { persisted } from 'svelte-persisted-store';
  import { makePeriod } from '$lib/kline/coms';
  import { derived as storeDerived } from 'svelte/store';
  import { fmtDateStr, fmtDuration, parseInputTime, formatLogTimes } from '$lib/dateutil';
  import type { OverlayCreate } from 'klinecharts';
  import type { TradeInfo } from '$lib/kline/types';
  import { pagination, orderCard } from '$lib/Snippets.svelte';
  import {getFirstValid, fmtNumber} from "$lib/common";

  import type { UnifiedBacktestReport } from '$lib/dev/types';
  import UnifiedReport from '$lib/results/UnifiedReport.svelte';
  import { readUnifiedReport, riskMetric } from '$lib/results/report';
  import { backtestSignals, backtestSnapshot, cancelBacktest, cancelled, isActive } from '$lib/backtest/api';
  import { backtestDraftSearch, researchTaskID } from '$lib/backtest/research';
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
  import SeriesOverlay from '$lib/results/SeriesOverlay.svelte';
  import { fillSummaryRows, metricExportRows, orderExportRows, recordedFillRows, type ReportOrder } from '$lib/results/report-download';
  import { drawdownPoints, equityPoints, normalizeWindow, returnPoints, type Benchmark, type Point, type TimeWindow } from '$lib/results/research';

  let id = $state('');
  let btPath = $state('');
  let detail = $state<BacktestDetail | null>(null);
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
  let exsMap = $state<Record<string, ExSymbol> | null>(null);
  let runInfo = $state<{ inputs: Record<string, unknown>; durationMS?: number; totalFee?: number }>();
  let resultSource = $state('');
  let benchmark = $state<Benchmark | null>(null);
  let windowStart = $state('');
  let windowEnd = $state('');
  let windowError = $state(false);
  let orderRequest = 0;
  const optimization = $derived(browser ? page.url.searchParams.get('optimization') ?? '' : '');
  const trial = $derived(browser ? page.url.searchParams.get('trial') ?? '' : '');
  const dailyEquity = $derived((detail as (BacktestDetail & { dailyEquity?: Point[] }) | null)?.dailyEquity);
  const equity = $derived(equityPoints(detail as (BacktestDetail & { dailyEquity?: Point[] }) | null));
  const bounds = $derived<TimeWindow>([task?.startAt || detail?.startMS || 0, task?.stopAt || detail?.endMS || 0]);
  const selectedDate = (ms: number) => fmtDateStr(ms, 'YYYY-MM-DDTHH:mm:ss', $displayTimezone);

  function showResearchValue(value: unknown) {
    if (value == null || value === '') return '—';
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
  const selection = $derived<TimeWindow | null>(startMS > 0 && endMS > startMS ? [startMS, endMS] : null);
  let odNums = $state<number[]>();
  
  // 排序相关状态
  let sortField = $state('');
  let sortOrder = $state<'asc' | 'desc'>('asc');
  
  // 时间筛选器状态
  let startDate = $state('');
  let endDate = $state('');

  // 日志相关状态
  let logs = $state('');
  let logStart = $state(-1);
  let loadingLogs = $state(false);
  let logStatus = $state('');
  let logError = $state(false);
  let datedLogs = $state(false);
  let logRequest = 0;
  let assetsUrl = $derived.by(() => {
    return `${$site.apiHost}/api/dev/bt_html?task_id=${id}&type=assets`;
  })
  let entersUrl = $derived.by(() => {
    return `${$site.apiHost}/api/dev/bt_html?task_id=${id}&type=enters`;
  })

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
  const TRADE_GROUP = 'ban_trades';
  
  const kcCtx = writable<ChartCtx>(new ChartCtx());
  let saveRaw = new ChartSave();
  saveRaw.key = 'chart';
  const kcSave = persisted(saveRaw.key, saveRaw);
  let kc = $state<Chart|null>(null);


  let activeGroupTab = $state<'pairs' | 'dates' | 'profits' | 'enters' | 'exits'>('pairs');
  const groupRows = $derived.by(() => {
    const groups = {
      pairs: detail?.pairGrps, dates: detail?.dateGrps, profits: detail?.profitGrps,
      enters: detail?.enterGrps, exits: detail?.exitGrps
    }[activeGroupTab];
    const hasRiskMetrics = activeGroupTab !== 'dates' && activeGroupTab !== 'profits';
    return (groups ?? []).map(group => ({
      group: group.title,
      order_count: group.orderNum,
      win_rate_pct: group.orderNum ? group.winCount * 100 / group.orderNum : null,
      total_profit: group.profitSum,
      return_on_cost_pct: group.costSum ? group.profitSum * 100 / group.costSum : null,
      sharpe: hasRiskMetrics ? group.sharpe ?? null : null,
      sortino: hasRiskMetrics ? group.sortino ?? null : null,
      ulcer_index_pct: hasRiskMetrics ? group.ulcerIndex ?? null : null,
      ulcer_performance_index: hasRiskMetrics ? group.ulcerPerformanceIndex ?? null : null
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
        if (initial) alerts.error(rsp.msg || m.bt_request_failed());
        return;
      }
      if (cancelling && !initial) return;
      const old = lifecycle;
      lifecycle = rsp.data.status;
      if (lifecycle === cancelled) return;
      if (isActive(lifecycle)) {
        if (initial) setActiveTab('logs');
      } else if (initial || old !== lifecycle) {
        await loadDetail();
      }
    } finally {
      checkingStatus = false;
    }
  }

  async function cancelTask() {
    if (!await modals.confirm(m.bt_confirm_cancel({ id }))) return;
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
    if(rsp.code != 200) {
      alerts.error(rsp.msg || 'load detail failed');
      return;
    }
    console.log('load task detail', rsp);
    btPath = rsp.path;
    detail = rsp.detail;
    unified = readUnifiedReport(rsp.unified);
    invalidUnified = rsp.unified && !unified ? rsp.unified : null;
    if (invalidUnified) alerts.error(m.result_invalid_report());
    task = rsp.task;
    runInfo = rsp.research;
    resultSource = rsp.result_source === 'run.json' || rsp.result_source === 'detail.json' ? rsp.result_source : '';
    exsMap = rsp.exsMap;
    if(detail) {
      odNums = detail.plots?.odNum;
      if (task?.status === 3) activeTab = 'overview';
    }else if (unified || invalidUnified) {
      odNums = [];
      activeTab = 'overview';
    }else{
      odNums = [];
      setActiveTab('logs');
    }
  }

  async function loadLifecycle(orderId: number) {
    const resultIndex = detailOrder?.resultIndex;
    if (resultIndex === undefined) return [];
    const result = await getApi('/dev/bt_order_lifecycle', { task_id: id, order_id: orderId, result: resultIndex });
    if (result.code === 404) return [];
    if (result.code !== 200) throw new Error(result.msg);
    return simulatedOrderLifecycle(result.events ?? []);
  }

  async function loadTradeSummary() {
    const start = startMS || parseInputTime(startDate);
    const end = endMS || parseInputTime(endDate ? endDate + 'T23:59:59.999' : '');
    if (Number.isNaN(start) || Number.isNaN(end)) return { code: 400, msg: m.invalid_input_time() };
    return getApi('/dev/bt_orders', {
      task_id: id, summary: true, symbol, strategy, enter_tag: enterTag, exit_tag: exitTag,
      start_ms: start, end_ms: end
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
    const rsp = await getApi('/dev/bt_orders', { ...orderQuery(), page, page_size: pageSize });
    if (rsp.code !== 200 || !Array.isArray(rsp.orders)) throw new Error(m.research_orders_unavailable());
    const items: ReportOrder[] = rsp.orders.map((order: InOutOrder, index: number) => ({
      ...order, resultIndex: rsp.result_indices?.[index]
    }));
    return { items, total: rsp.total as number };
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

  async function loadOrderExport(fills = false) {
    const result = await requestOrders(1, orderExportLimit);
    if (result.total > orderExportLimit) throw new Error(m.research_export_order_limit({ count: orderExportLimit }));
    return fills ? fillSummaryRows(result.items) : orderExportRows(result.items);
  }

  async function loadRecordedFillsExport() {
    const query = { task_id: id, symbol, start_ms: selection?.[0], end_ms: selection?.[1] };
    const selectedStrategy = strategy;
    const records: SignalRecord[] = [];
    let cursor: string | undefined;
    for (let page = 0; page < 50; page++) {
      const result = await backtestSignals(query, cursor, 500);
      if (!result.available) throw new Error(m.research_recorded_fills_unavailable());
      records.push(...result.records.filter(record =>
        record.kind === 'fill' && (!selectedStrategy || record.strategy === selectedStrategy)));
      cursor = result.next_cursor;
      if (!cursor) return recordedFillRows(records);
    }
    throw new Error(m.research_export_event_limit());
  }

  async function loadConfig() {
    const rsp = await getApi('/dev/bt_config', { task_id: id });
    if(rsp.code != 200) {
      alerts.error(rsp.msg || 'load config failed');
      return;
    }
    configText = rsp.data;
    if(editor) {
      editor.setValue('config.yml', configText);
    }
  }

  async function loadLogs(refresh = false) {
    if (!refresh && (loadingLogs || logStart === 0)) return;
    if (refresh) {
      logStart = -1;
      logs = '';
      logStatus = '';
      datedLogs = false;
    }
    const request = ++logRequest;
    loadingLogs = true;
    logError = false;
    const rsp = await getApi('/dev/bt_logs', {
      task_id: id,
      end: logStart,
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
    logStart = rsp.start;
  }

  async function loadStratTree() {
    const rsp = await getApi('/dev/bt_strat_tree', { task_id: id });
    if(rsp.code != 200) {
      console.error('load strat tree failed', rsp);
      alerts.error(rsp.msg || 'load strat tree failed');
      return;
    }
    treeData.set(buildTree(rsp.data, true));
  }

  async function onTreeClick(event: { node: Node; collapsed: boolean }) {
    treeActive = event.node.id;
    if (!event.node.id.endsWith('/')) {
      const rsp = await getApi('/dev/bt_strat_text', { task_id: id, path: event.node.id });
      if(rsp.code != 200) {
        alerts.error(rsp.msg || 'load file content failed');
        return;
      }
      stratCodeContent = rsp.data;
      if(editor) {
        editor.setValue(event.node.name, stratCodeContent);
      }
    }
  }

  function changeTimeRange(start: number, end: number) {
    const duration = bounds[1] - bounds[0];
    const range = normalizeWindow(bounds, bounds[0] + start * duration / 1000, bounds[0] + end * duration / 1000);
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
      timeRange.start = range ? (range[0] - bounds[0]) * 1000 / duration : 0;
      timeRange.end = range ? (range[1] - bounds[0]) * 1000 / duration : 1000;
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
    const range = normalizeWindow(bounds, order.enter_at - step * 30, (order.exit_at || order.enter_at) + step * 10);
    if (range) selectWindow(range);
    activeTab = 'analysis';
    onOrderAnalysis(order);
    void loadOrders();
  }

  function showKline(range: TimeWindow, exs?: ExSymbol, timeframe?: string) {
    if (!exs) exs = Object.values(exsMap ?? {}).find(item => task?.pairs.split(',').includes(item.symbol));
    if (!exs) return;
    signalWindow = null;
    chartOrderRequest++;
    const period = makePeriod(timeframe || task?.periods.split(',')[0] || '1h');
    kcSave.update(c => {
      c.symbol = { market: exs.market, exchange: exs.exchange, ticker: exs.symbol, name: exs.symbol, shortName: exs.symbol };
      c.period = period;
      c.dateStart = fmtDateStr(range[0], 'YYYYMMDD', $displayTimezone);
      c.dateEnd = fmtDateStr(range[1] + 86400000, 'YYYYMMDD', $displayTimezone);
      return c;
    });
    kcCtx.update(c => {
      [c.timeStart, c.timeEnd] = range;
      c.fireOhlcv += 1;
      return c;
    });
  }

  function formatNumber(num: number, decimals = 2) {
    if(!num) return '0';
    if(decimals >= 6 && num > 1){
      decimals = 4;
    }
    return num.toFixed(decimals);
  }

  function onOrderAnalysis(order: InOutOrder) {
    focusTime = undefined;
    clickOrder = order.id
    drawOrder = order;
    const exs = exsMap?.[order.symbol];
    if(!exs) {
      alerts.error(`symbol ${order.symbol} not found in ${Object.keys(exsMap || {}).length} items`);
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

  async function drawChartOrders(startMS: number, endMS: number){
    if(!drawOrder || !kc)return
    const chart = kc.getChart();
    if (!chart) return;
    const request = ++chartOrderRequest;
    if (drawMultiple){
      // load orders for specified range
      const rsp = await getApi('/dev/bt_orders', {
        task_id: id,
        page: 1,
        page_size: 1000,
        symbol: drawOrder.symbol,
        start_ms: startMS,
        end_ms: endMS
      })
      if (request !== chartOrderRequest) return;
      if(rsp.code != 200) {
        alerts.error(rsp.msg || 'load orders failed');
        return;
      }
      pairOrders = rsp.orders;
    }

    // 绘制筛选后的订单
    pairOrders.forEach(td => {
      const color = td.short ? '#FF9600' : '#1677FF';
      const exitColor = td.short ? '#935EBD' : '#01C5C4';
      const inAction = `${td.short ? m.open_short() : m.open_long()}`;
      const outAction = `${td.short ? m.close_short() : m.close_long()}`;
      const isActive = td.id === drawOrder?.id;
      const enterMS = getFirstValid([td.enter?.update_at, td.enter?.create_at, td.enter_at]);

      const inText = `${inAction} ${td.enter_tag} ${td.leverage}x
${td.strategy}
${m.order()}: ${td.enter?.order_id}
${m.entry()}: ${fmtDateStr(enterMS, undefined, $displayTimezone)}
${m.price()}: ${td.enter?.average?.toFixed(5)}
${m.amount()}: ${td.enter?.amount.toFixed(6)}
${m.cost()}: ${td.quote_cost?.toFixed(2)}`;

      const points = [{
        timestamp: enterMS,
        value: getFirstValid([td.enter?.average, td.enter?.price, td.init_price])
      }];

      if (td.exit && td.exit.filled) {
        const exitMS = getFirstValid([td.exit?.update_at, td.exit?.create_at, td.exit_at]);
        const outText = `${outAction} ${td.exit_tag} ${td.leverage}x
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
            active: isActive,
          } as TradeInfo
        } as OverlayCreate)
        return;
      }
      if(!isActive)return;

      chart.createOverlay({
        name: 'note',
        groupId: TRADE_GROUP,
        points,
        extendData: {
          line_color: color,
          in_color: color,
          in_text: inText,
        } as TradeInfo
      } as OverlayCreate);
    });
  }

  function onOrderDetail(order: InOutOrder) {
    detailOrder = order;
    showOrderModal = true;
    if (signalAvailable === undefined && !checkingSignals) {
      checkingSignals = true;
      void backtestSignals({ task_id: id }, undefined, 1).then(page => {
        signalAvailable = page.available;
      }).catch(() => {}).finally(() => { checkingSignals = false; });
    }
  }

  function formatPercent(num: number, decimals = 1) {
    if(!num) return '0%';
    return num.toFixed(decimals) + '%';
  }

  function calcAnnualizedReturnPct(startMS: number, endMS: number, totalReturnPct: number) {
    const durationDays = (endMS - startMS) / (24 * 60 * 60 * 1000);
    if (durationDays <= 0) return 0;
    const base = 1 + totalReturnPct / 100;
    if (base <= 0) return -100;
    return (Math.pow(base, 365 / durationDays) - 1) * 100;
  }

  function formatDuration(ms: number) {
    const hours = Math.floor(ms / (3600 * 1000));
    const minutes = Math.floor((ms % (3600 * 1000)) / (60 * 1000));
    if(hours > 0) {
      return `${hours}h${minutes}m`;
    }
    return `${minutes}m`;
  }

  const klineLoad = storeDerived(kcCtx, ($ctx) => $ctx.klineLoaded);
  $effect(() => {
    const current = signalWindow;
    if (!current) return;
    const enabled = activeTab === 'analysis' && showFills && !!drawOrder;
    if (enabled) void drawChartOrders(current.bars[0].timestamp, current.bars[current.bars.length - 1].timestamp);
    return () => {
      chartOrderRequest++;
      current.chart.removeOverlay({ groupId: TRADE_GROUP });
    };
  });

  klineLoad.subscribe(val => {
    const chart = kc?.getChart();
    if (!chart) return;

    chart.removeOverlay({ groupId: TRADE_GROUP });
    const klineDatas = chart.getDataList();
    const tfMSecs = $kcSave.period.secs * 1000;
    signalWindow = klineDatas.length && tfMSecs > 0 ? {
      chart, bars: [...klineDatas], symbol: $kcSave.symbol.ticker,
      timeframe: $kcSave.period.timeframe, step: tfMSecs
    } : null;
    if (!klineDatas.length) return;

    if (focusTime !== undefined) {
      const rightEdge = Math.min(focusTime + 30 * tfMSecs, klineDatas[klineDatas.length - 1].timestamp);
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
    const scale =  (range.to - range.from) / showBarNum;
    
    // 执行缩放和定位
    chart.scrollToTimestamp(showEndMS, 0);
    setTimeout(() => {
      chart.zoomAtTimestamp(scale, showEndMS, 0);
    }, 10);
  });

  interface TableColumn {
    title: string;
    field: keyof GroupData;
    format?: (value: any, row: GroupData) => string;
  }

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
    [key: string]: any;
  }

  function handlePageChange(newPage: number) {
    currentPage = newPage;
    loadOrders();
  }

  function handlePageSizeChange(newSize: number) {
    pageSize = newSize;
    loadOrders();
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
  
  // 获取排序图标
  function getSortIcon(field: string): string {
    if (sortField !== field) return '↕';
    return sortOrder === 'asc' ? '↑' : '↓';
  }

  // 定义导航菜单项
  let navItems = $derived.by(() => {
    const items = []
    if ((unified || invalidUnified) && !detail) {
      return [
        { id: 'overview', label: m.overview(), icon: 'home' },
        { id: 'config', label: m.configuration(), icon: 'config' },
        { id: 'logs', label: m.bt_logs(), icon: 'document-text' }
      ];
    }
    
    if (task?.status == 3) {
      if (detail) {
        items.push(
          { id: 'overview', label: m.overview(), icon: 'home' },
          { id: 'assets', label: m.bt_assets(), icon: 'chart-bar' },
          { id: 'enters', label: m.bt_enters(), icon: 'double-right' }
        );
      }
      
      items.push({ id: 'config', label: m.configuration(), icon: 'config' });
      
      if (detail) {
        items.push(
          { id: 'orders', label: m.orders(), icon: 'number-list' },
          { id: 'analysis', label: m.bt_analysis(), icon: 'calculate' },
          { id: 'strat_code', label: m.bt_strat_code(), icon: 'code' }
        );
      }
    }
    
    items.push({ id: 'logs', label: m.bt_logs(), icon: 'document-text' });
    return items;
  });

  // 组织次要统计信息的数据，返回最大3列的二维数组
  function getInfoColumns() {
    if (!detail || !task) return [];
    return [
      [
        { label: m.strategy(), value: task?.strats || '-' },
        { label: m.time_period(), value: task?.periods || '-' },
        { label: m.start_time(), value: fmtDateStr(detail.startMS, undefined, $displayTimezone), value_tip: $displayTimezone },
        { label: m.end_time(), value: fmtDateStr(detail.endMS, undefined, $displayTimezone), value_tip: $displayTimezone },
      ],[
        { label: m.total_invest(), value: task?.walletAmount ? formatNumber(task.walletAmount) : formatNumber(detail.totalInvest) },
        { label: m.final_balance(), value: formatNumber(detail.finBalance) },
        { label: m.total_withdraw(), value: formatNumber(detail.finWithdraw) },
        { label: m.tot_fee(), value: `${formatNumber(detail.totFee)} (${formatPercent(detail.totFee/detail.totProfit*100)})` },
      ],[
        { label: m.max_drawdown(), value: `${formatPercent(detail.maxDrawDownPct)} (${formatNumber(detail.maxDrawDownVal)} USD)`},
        { label: m.bar_num(), value: detail.barNum.toString() },
        { label: m.symbol(), value: task?.pairs ? showPairs(task.pairs) : '-' },
        { label: m.max_open_orders(), value: detail.maxOpenOrders.toString() }
      ]
    ];
  }

  function setActiveTab(tab: string) {
    activeTab = tab;
    if(activeTab === 'orders') {
      loadOrders();
    } else if(activeTab === 'config') {
      loadConfig();
    } else if(activeTab === 'logs') {
      loadLogs(true);
    } else if(activeTab === 'strat_code') {
      loadStratTree();
    } else if(activeTab === 'analysis') {
      loadOrders().then(() => {
        if (activeTab !== 'analysis') return;
        if(orders.length > 0) {
          onOrderAnalysis(orders[0]);
        } else if (selection) {
          showKline(selection);
        }
      });
      setTimeout(() => {
        kc?.getChart()?.resize();
      }, 100)
    }
  }
</script>

{#if optimization && trial}
  {#key `${optimization}:${trial}`}<TrialReport {optimization} {trial} />{/key}
{:else}
<div class="min-w-0 px-4 py-6 flex-1 flex flex-col">
  <div class="flex flex-wrap justify-between items-center gap-4 mb-6">
    <div class="flex flex-wrap items-center gap-4 min-w-0">
      <h1 class="text-2xl font-bold">{m.bt_report()}: {id}</h1>
      <div class="text-sm opacity-75 break-all">{btPath}</div>
    </div>
    <div class="flex flex-wrap gap-2">
      {#if lifecycle}
        <a class="btn btn-sm btn-outline" href={localizeHref(`/backtest/new?from=${encodeURIComponent(id)}`)}>{m.bt_copy_config()}</a>
      {/if}
      {#if researchTaskID(id)}
        <a class="btn btn-sm btn-ghost" href={localizeHref(`${resolve('/(dev)/tasks')}?id=${id}`)}>{m.task_id()} #{id}</a>
        {#if lifecycle === 3}
          <a class="btn btn-sm btn-outline" href={localizeHref(`${resolve('/(dev)/optimize')}?${backtestDraftSearch(id)}`)}>{m.research_optimize_draft()}</a>
          <a class="btn btn-sm btn-ghost" href={localizeHref(`${resolve('/(dev)/trade')}?intent=paper-preview&${backtestDraftSearch(id)}`)}>{m.research_paper_preview()}</a>
        {/if}
      {/if}
      {#if isActive(lifecycle)}
        <button class="btn btn-sm btn-outline" disabled={cancelling} onclick={cancelTask}>{m.bt_cancel_task()}</button>
      {/if}
      <button class="btn btn-sm btn-ghost gap-2" onclick={() => history.back()}>
        <Icon name="double-left" class="size-4" />
        {m.back()}
      </button>
    </div>
  </div>
  {#if runInfo}
    <section class="mb-5 border-y border-base-300 py-3" aria-label={m.research_run_info()}>
      <h2 class="mb-2 font-semibold">{m.research_run_info()}</h2>
      <dl class="grid grid-cols-2 gap-x-4 gap-y-2 text-sm md:grid-cols-4 xl:grid-cols-6">
        <div><dt>{m.research_binary_version()}</dt><dd>{showResearchValue(runInfo.inputs.binaryVersion)}</dd></div>
        <div><dt>{m.bt_strategy_version()}</dt><dd class="break-all">{showResearchValue(runInfo.inputs.strategyVersion)}</dd></div>
        <div><dt>{m.time_range()}</dt><dd class="tabular-nums">{bounds[0] ? selectedDate(bounds[0]) + ' → ' + selectedDate(bounds[1]) : '—'}</dd></div>
        <div><dt>{m.bt_data_source()}</dt><dd class="break-all">{showResearchValue(runInfo.inputs.dataSource)}</dd></div>
        <div><dt>{m.research_runtime()}</dt><dd class="tabular-nums">{runInfo.durationMS == null ? '—' : formatDuration(runInfo.durationMS)}</dd></div>
        <div><dt>{m.tot_fee()}</dt><dd class="tabular-nums">{runInfo.totalFee == null ? '—' : formatNumber(runInfo.totalFee)}</dd></div>
        <div class="col-span-2"><dt>{m.research_config_hash()}</dt><dd class="break-all font-mono text-xs">{showResearchValue(runInfo.inputs.configFingerprint)}</dd></div>
        <div class="col-span-2"><dt>{m.research_input_hash()}</dt><dd class="break-all font-mono text-xs">{showResearchValue(runInfo.inputs.inputFingerprint)}</dd></div>
        <div><dt>{m.bt_costs()}</dt><dd class="break-all">{showResearchValue(runInfo.inputs.fees)}</dd></div>
        <div><dt>{m.live_config_display_timezone()}</dt><dd>{showResearchValue(runInfo.inputs.displayTimezone)}</dd></div>
      </dl>
      <p class="mt-2 text-xs opacity-75">{m.research_input_scope()}</p>
      <div class="mt-3 border-t border-base-300 pt-3"><RunProvenance source={resultSource} /></div>
    </section>
  {/if}

  {#if lifecycle === cancelled}
    <p class="rounded bg-base-200 p-4" role="status">{m.bt_cancelled()}</p>
  {:else}
  <div class="flex flex-col md:flex-row gap-4 flex-1 min-w-0">
    <!-- 左侧导航 -->
    <div class="w-full md:w-[13%] flex-shrink-0">
      <ul class="menu w-full bg-base-200 rounded-box">
        {#each navItems as item}
          <li>
            <button class:menu-active={activeTab === item.id} onclick={() => setActiveTab(item.id)}>
              <Icon name={item.icon} class="size-4" />
              {item.label}
            </button>
          </li>
        {/each}
      </ul>
      {#if activeTab == 'analysis'}
      <div class="flex flex-col gap-3 bg-base-200 mt-4 p-4 rounded-box">
        <fieldset class="fieldset">
          <input id="symbol" type="text" class="input w-full"
            bind:value={symbol} onchange={loadOrders} placeholder={m.symbol()}
          />
        </fieldset>
        <fieldset class="fieldset">
          <input id="strategy" type="text" class="input w-full"
            bind:value={strategy} onchange={loadOrders} placeholder={m.strategy()}
          />
        </fieldset>
        <fieldset class="fieldset">
          <input id="enterTag" type="text" class="input w-full"
            bind:value={enterTag} onchange={loadOrders} placeholder={m.enter_tag()}
          />
        </fieldset>
        <fieldset class="fieldset">
          <input id="exitTag" type="text" class="input w-full"
            bind:value={exitTag} onchange={loadOrders} placeholder={m.exit_tag()}
          />
        </fieldset>
        <button class="btn btn-sm btn-primary mt-2" onclick={loadOrders}>
          {m.load_orders()}
        </button>
      </div>
      {/if}
    </div>

    <!-- 右侧内容 -->
    <div class="flex-1 flex flex-col min-w-0">
      {#if selection && activeTab !== 'assets'}
        <div class="mb-3 flex flex-wrap items-center gap-2 text-sm">
          <span>{m.research_selection()} · {selectedDate(selection[0])} – {selectedDate(selection[1])}</span>
          <button class="btn btn-xs btn-ghost" onclick={() => selectWindow(null)}>{m.reset()}</button>
        </div>
      {/if}
      <!-- K线图区域 -->
      <div class="h-[60vh] flex flex-col" class:hidden={activeTab !== 'analysis'}>
        {#if activeTab === 'analysis'}
          <SignalLayers taskID={id} window={signalWindow} bind:signals={showSignals} bind:fills={showFills} />
        {/if}
        <Chart class="border min-h-0 overflow-hidden" bind:this={kc} ctx={kcCtx} save={kcSave} customLoad={true}/>
        <div class="flex justify-between shrink-0">
          <RangeSlider class="mb-1 mt-3" data={odNums} bind:start={timeRange.start} bind:end={timeRange.end} change={changeTimeRange} />
          <label class="label cursor-pointer justify-end">
            <input type="checkbox" class="toggle toggle-primary" title={m.draw_multi_orders()} bind:checked={drawMultiple} 
              onchange={() => {
                drawOrder && onOrderAnalysis(drawOrder)
              }}/>
          </label>
        </div>
      </div>
      {#if activeTab === 'overview' && unified}
        <UnifiedReport report={unified} />
      {:else if activeTab === 'overview' && invalidUnified}
        <div role="alert" class="alert alert-error">{m.result_invalid_report()}</div>
        <pre class="overflow-auto max-h-[60vh] rounded-box bg-base-100 p-4 text-sm">{JSON.stringify(invalidUnified, null, 2)}</pre>
      {:else if activeTab === 'overview' && detail}
        {#if task?.status == 3}
        <!-- 重要统计信息 -->
        {@const startMS = detail.startMS || task?.startAt || 0}
        {@const endMS = detail.endMS || task?.stopAt || 0}
        {@const durationDays = (endMS - startMS) / (24 * 60 * 60 * 1000)}
        {@const annualizedReturnPct = calcAnnualizedReturnPct(startMS, endMS, detail.totProfitPct)}
        <div class="mb-3">
          <ReportDownload filename={`backtest-${id}-metrics`} rows={metricExportRows({
            initial_equity: task?.walletAmount || detail.totalInvest,
            final_balance: detail.finBalance,
            total_withdrawn: detail.finWithdraw,
            total_profit: detail.totProfit,
            total_return_pct: detail.totProfitPct,
            annualized_return_pct: durationDays > 0 && Number.isFinite(annualizedReturnPct) ? annualizedReturnPct : null,
            win_rate_pct: detail.winRatePct,
            order_count: detail.orderNum,
            max_open_orders: detail.maxOpenOrders,
            bar_count: detail.barNum,
            max_drawdown_pct: detail.maxDrawDownPct,
            max_drawdown_amount: detail.maxDrawDownVal,
            sampled_max_drawdown_pct: detail.showDrawDownPct,
            sampled_max_drawdown_amount: detail.showDrawDownVal,
            sharpe: detail.sharpeRatio,
            sortino: detail.sortinoRatio,
            ulcer_index_pct: detail.ulcerIndex,
            ulcer_performance_index: detail.ulcerPerformanceIndex,
            total_fee: detail.totFee
          })} />
        </div>
        <div class="grid grid-cols-2 lg:grid-cols-4 2xl:grid-cols-8 bg-base-100 shadow mb-6">
          {@render statCard(
            m.init_amount(),
            'text-success',
            formatNumber(task?.walletAmount || 0, 0),
            `${m.leverage()} ${task?.leverage}x${task?.stakeAmount ? ` · ${m.stake_amt()} ${formatNumber(task.stakeAmount, 0)}` : ''}`
          )}

          {@render statCard(
            m.profit_rate(),
            'text-success',
            formatPercent(detail.totProfitPct, 1),
            `${m.tot_profit()} ${formatNumber(detail.totProfit, 2)}`
          )}

          {@render statCard(
            m.annualized_return(),
            'text-success',
            formatPercent(annualizedReturnPct, 1),
            durationDays > 0 ? `${formatNumber(durationDays, 1)}d` : ''
          )}

          {@render statCard(
            m.win_rate(), '',
            formatPercent(detail.winRatePct),
            `${m.order_num()} ${detail.orderNum}`
          )}
          
          {@render statCard(
            m.max_drawdown(),
            'text-warning',
            formatPercent(detail.showDrawDownPct),
            `${formatNumber(detail.showDrawDownVal)} USD`
          )}

          {@render statCard(
            m.sharpe_sortino(), '',
            formatNumber(detail.sharpeRatio, 2),
            formatNumber(detail.sortinoRatio, 2)
          )}
          {@render statCard(m.ulcer_index(), '', riskMetric(detail.ulcerIndex, '%'), '')}
          {@render statCard(m.ulcer_performance_index(), '', riskMetric(detail.ulcerPerformanceIndex), '')}
        </div>

        <!-- 次要统计信息 -->
        {@const infoColumns = getInfoColumns()}
        <div class="grid grid-cols-1 lg:grid-cols-2 xl:grid-cols-3 gap-6 mb-6">
          {#each infoColumns as column, idx}
            <!-- 使用响应式类控制显示 -->
            <div class="bg-base-200 rounded-box p-4 
                        {idx === 2 ? 'lg:col-span-2 xl:col-span-1' : ''}">
              <div class="space-y-3">
                {#each column as item}
                  <div class="flex justify-between items-center">
                    <span class="text-sm opacity-75">{item.label}</span>
                    <span class="text-sm font-medium" title="{item.value_tip}">{item.value}</span>
                  </div>
                {/each}
              </div>
            </div>
          {/each}
        </div>

        <!-- 分组统计 -->
        <div class="card bg-base-200 mb-6">
          <div class="card-body">
            <div role="tablist" class="tabs tabs-boxed mb-4 flex-wrap">
              <button role="tab" 
                class="tab" 
                class:tab-active={activeGroupTab === 'pairs'}
                onclick={() => activeGroupTab = 'pairs'}>
                <Icon name="chart-bar" class="size-4 mr-2" />
                {m.stat_by_pairs()}
              </button>
              <button role="tab" 
                class="tab"
                class:tab-active={activeGroupTab === 'dates'}
                onclick={() => activeGroupTab = 'dates'}>
                <Icon name="calender" class="size-4 mr-2" />
                {m.stat_by_dates()}
              </button>
              <button role="tab" 
                class="tab"
                class:tab-active={activeGroupTab === 'profits'}
                onclick={() => activeGroupTab = 'profits'}>
                <Icon name="dollar" class="size-4 mr-2" />
                {m.stat_by_profits()}
              </button>
              <button role="tab" 
                class="tab"
                class:tab-active={activeGroupTab === 'enters'}
                onclick={() => activeGroupTab = 'enters'}>
                <Icon name="chevron-right" class="size-4 mr-2" />
                {m.stat_by_enters()}
              </button>
              <button role="tab" 
                class="tab"
                class:tab-active={activeGroupTab === 'exits'}
                onclick={() => activeGroupTab = 'exits'}>
                <Icon name="chevron-down" class="size-4 mr-2" />
                {m.stat_by_exits()}
              </button>
            </div>

            {#key activeGroupTab}
              {#if groupRows.length}
                <ReportDownload filename={`backtest-${id}-groups-${activeGroupTab}`}
                  label={m.research_export_groups()} rows={groupRows} />
              {:else}
                <p role="status" class="text-sm opacity-75">{m.no_data()}</p>
              {/if}
            {/key}

            <!-- 按品种统计 -->
            {#if activeGroupTab === 'pairs' && detail.pairGrps?.length > 0}
              {@render groupTable(detail.pairGrps as GroupData[], [
                { title: m.symbol(), field: 'title' },
                { title: m.order_num(), field: 'orderNum' },
                { title: m.win_rate(), field: 'winCount', format: (v, g) => formatPercent(v * 100 / (g.orderNum || 1)) },
                { title: m.tot_profit(), field: 'profitSum', format: v => formatNumber(v) },
                { title: m.profit_rate(), field: 'profitSum', format: (v, g) => formatPercent(v * 100 / g.costSum) },
                { title: m.sharpe_ratio() + '/' + m.sortino_ratio(), field: 'sharpe', format: (v, g) => `${formatNumber(v, 2)} / ${formatNumber(g.sortino, 2)}` },
                { title: m.ulcer_index(), field: 'ulcerIndex', format: v => riskMetric(v, '%') },
                { title: m.ulcer_performance_index(), field: 'ulcerPerformanceIndex', format: v => riskMetric(v) }
              ])}
            {/if}

            <!-- 按日期统计 -->
            {#if activeGroupTab === 'dates' && detail.dateGrps?.length > 0}
              <div class="overflow-x-auto">
                <table class="table">
                  <thead>
                    <tr>
                      <th>{m.date()}</th>
                      <th>{m.order_num()}</th>
                      <th>{m.win_rate()}</th>
                      <th>{m.tot_profit()}</th>
                      <th>{m.profit_rate()}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {#each detail.dateGrps as group}
                      <tr>
                        <td>{group.title}</td>
                        <td>{group.orderNum || 0}</td>
                        <td>{formatPercent(group.winCount * 100 / (group.orderNum || 1))}</td>
                        <td>{formatNumber(group.profitSum)}</td>
                        <td>{formatPercent(group.profitSum * 100 / group.costSum)}</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
            {/if}

            <!-- 按收益区间统计 -->
            {#if activeGroupTab === 'profits' && detail.profitGrps?.length > 0}
              <div class="overflow-x-auto">
                <table class="table">
                  <thead>
                    <tr>
                      <th>{m.profit_range()}</th>
                      <th>{m.order_num()}</th>
                      <th>{m.win_rate()}</th>
                      <th>{m.tot_profit()}</th>
                      <th>{m.profit_rate()}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {#each detail.profitGrps as group}
                      <tr>
                        <td>{group.title}</td>
                        <td>{group.orderNum || 0}</td>
                        <td>{formatPercent(group.winCount * 100 / (group.orderNum || 1))}</td>
                        <td>{formatNumber(group.profitSum)}</td>
                        <td>{formatPercent(group.profitSum * 100 / group.costSum)}</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
            {/if}

            <!-- 按入场信号统计 -->
            {#if activeGroupTab === 'enters' && detail.enterGrps?.length > 0}
              <div class="overflow-x-auto">
                <table class="table">
                  <thead>
                    <tr>
                      <th>{m.enter_tag()}</th>
                      <th>{m.order_num()}</th>
                      <th>{m.win_rate()}</th>
                      <th>{m.tot_profit()}</th>
                      <th>{m.profit_rate()}</th>
                      <th>{m.sharpe_ratio()}/{m.sortino_ratio()}</th>
                      <th>{m.ulcer_index()}</th>
                      <th>{m.ulcer_performance_index()}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {#each detail.enterGrps as group}
                      <tr>
                        <td>{group.title}</td>
                        <td>{group.orderNum || 0}</td>
                        <td>{formatPercent(group.winCount * 100 / (group.orderNum || 1))}</td>
                        <td>{formatNumber(group.profitSum)}</td>
                        <td>{formatPercent(group.profitSum * 100 / group.costSum)}</td>
                        <td>{formatNumber(group.sharpe, 2)} / {formatNumber(group.sortino, 2)}</td>
                        <td>{riskMetric(group.ulcerIndex, '%')}</td>
                        <td>{riskMetric(group.ulcerPerformanceIndex)}</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
            {/if}

            <!-- 按出场信号统计 -->
            {#if activeGroupTab === 'exits' && detail.exitGrps?.length > 0}
              <div class="overflow-x-auto">
                <table class="table">
                  <thead>
                    <tr>
                      <th>{m.exit_tag()}</th>
                      <th>{m.order_num()}</th>
                      <th>{m.win_rate()}</th>
                      <th>{m.tot_profit()}</th>
                      <th>{m.profit_rate()}</th>
                      <th>{m.sharpe_ratio()}/{m.sortino_ratio()}</th>
                      <th>{m.ulcer_index()}</th>
                      <th>{m.ulcer_performance_index()}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {#each detail.exitGrps as group}
                      <tr>
                        <td>{group.title}</td>
                        <td>{group.orderNum || 0}</td>
                        <td>{formatPercent(group.winCount * 100 / (group.orderNum || 1))}</td>
                        <td>{formatNumber(group.profitSum)}</td>
                        <td>{formatPercent(group.profitSum * 100 / group.costSum)}</td>
                        <td>{formatNumber(group.sharpe, 2)} / {formatNumber(group.sortino, 2)}</td>
                        <td>{riskMetric(group.ulcerIndex, '%')}</td>
                        <td>{riskMetric(group.ulcerPerformanceIndex)}</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
            {/if}

          </div>
        </div>
        {/if}

      {:else if activeTab === 'assets'}
        {#if equity.length >= 2 && bounds[1] > bounds[0]}
          <div class="space-y-4">
            <BenchmarkControl taskID={id} update={value => benchmark = value} />
            <form class="flex flex-wrap items-end gap-2" onsubmit={applyWindow}>
              <label class="fieldset"><span>{m.research_start()} ({$displayTimezone})</span>
                <input class="input input-sm" type="datetime-local" step="1" bind:value={windowStart} required />
              </label>
              <label class="fieldset"><span>{m.research_end()} ({$displayTimezone})</span>
                <input class="input input-sm" type="datetime-local" step="1" bind:value={windowEnd} required />
              </label>
              <button class="btn btn-sm btn-outline">{m.query()}</button>
              {#if selection}<button class="btn btn-sm btn-ghost" type="button" onclick={() => selectWindow(null)}>{m.reset()}</button>{/if}
              {#if windowError}<p class="text-error" role="alert">{m.invalid_input_time()}</p>{/if}
            </form>
            <ResearchChart label={m.bt_assets()} lines={[{label: m.bt_assets(), points: equity}]}
              {bounds} {selection} select={selectWindow} />
            <ResearchChart label={m.research_drawdown()} lines={[{label: m.research_drawdown(), points: drawdownPoints(equity)}]}
              {bounds} {selection} select={selectWindow} />
            {#if benchmark}
              <ResearchChart label={m.research_return()} lines={[
                {label: m.research_return(), points: returnPoints(equity)},
                {label: `${m.research_benchmark()} · ${benchmark.symbol}`, points: benchmark.points}
              ]} {bounds} {selection} select={selectWindow} />
            {/if}
            <details>
              <summary class="cursor-pointer">{m.research_original_assets()}</summary>
              <iframe src={assetsUrl} class="h-[520px] w-full" title={m.bt_assets()} loading="lazy"></iframe>
            </details>
          </div>
        {:else}
          <p class="mb-3 text-sm opacity-75" role="status">{m.research_curve_missing()}</p>
          <details>
            <summary class="cursor-pointer">{m.research_original_assets()}</summary>
            <iframe src={assetsUrl} class="h-[520px] w-full" title={m.bt_assets()} loading="lazy"></iframe>
          </details>
        {/if}
        <div class="my-4 border-t border-base-300 pt-4">
          <ReturnAnalytics {dailyEquity} />
        </div>

      {:else if activeTab === 'enters'}
        <iframe src={entersUrl} class="w-full flex-1" title={m.bt_enters()} ></iframe>

      {:else if activeTab === 'config'}
        <CodeMirror bind:this={editor} {theme} readonly={true} class="flex-1" />

      {:else if activeTab === 'orders'}
        <div class="flex flex-col gap-4 flex-1">
          {#key JSON.stringify([id, symbol, strategy, enterTag, exitTag, startMS, endMS, startDate, endDate])}
            <TradeSummary request={loadTradeSummary} />
          {/key}
          <!-- 过滤器 -->
          <div class="flex flex-wrap gap-3 items-end">
            <div class="form-control">
              <label class="label py-1">
                <span class="label-text text-xs">{m.symbol()}</span>
              </label>
              <input type="text" placeholder={m.symbol()} class="input input-sm w-28"
                bind:value={symbol} onchange={loadOrders}
              />
            </div>
            <div class="form-control">
              <label class="label py-1">
                <span class="label-text text-xs">{m.strategy()}</span>
              </label>
              <input type="text" placeholder={m.strategy()} class="input input-sm w-28"
                bind:value={strategy} onchange={loadOrders}
              />
            </div>
            <div class="form-control">
              <label class="label py-1">
                <span class="label-text text-xs">{m.enter_tag()}</span>
              </label>
              <input type="text" placeholder={m.enter_tag()} class="input input-sm w-28"
                bind:value={enterTag} onchange={loadOrders}
              />
            </div>
            <div class="form-control">
              <label class="label py-1">
                <span class="label-text text-xs">{m.exit_tag()}</span>
              </label>
              <input type="text" placeholder={m.exit_tag()} class="input input-sm w-28"
                bind:value={exitTag} onchange={loadOrders}
              />
            </div>
            <div class="form-control">
              <label class="label py-1">
                <span class="label-text text-xs">{m.start_time()}</span>
              </label>
              <input type="date" class="input input-sm w-36"
                bind:value={startDate} disabled={!!selection} onchange={loadOrders}
              />
            </div>
            <div class="form-control">
              <label class="label py-1">
                <span class="label-text text-xs">{m.end_time()}</span>
              </label>
              <input type="date" class="input input-sm w-36"
                bind:value={endDate} disabled={!!selection} onchange={loadOrders}
              />
            </div>
            <button class="btn btn-sm btn-primary" onclick={loadOrders}>
              {m.query()}
            </button>
            <button class="btn btn-sm btn-ghost" onclick={() => {
              symbol = '';
              strategy = '';
              enterTag = '';
              exitTag = '';
              startDate = '';
              endDate = '';
              sortField = '';
              sortOrder = 'asc';
              selectWindow(null);
            }}>
              {m.reset()}
            </button>
          </div>

          <div class="flex flex-wrap gap-x-6 gap-y-3">
            <ReportDownload filename={`backtest-${id}-orders`} label={m.research_export_orders()} load={loadOrderExport} />
            <ReportDownload filename={`backtest-${id}-fill-summary`} label={m.research_export_fill_summary()}
              load={() => loadOrderExport(true)} />
          </div>
          {#if loadingOrders}
            <p role="status">{m.loading()}</p>
          {:else if orderError}
            <p role="alert" class="text-error">{orderError}</p>
          {:else if !orders.length}
            <p role="status">{m.no_data()}</p>
          {/if}
          <!-- 订单表格 -->
          <div class="overflow-x-auto">
            <table class="table table-sm">
              <thead>
                <tr>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('symbol')}>
                    {m.symbol()} <span class="text-xs opacity-60">{getSortIcon('symbol')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('direction')}>
                    {m.direction()} <span class="text-xs opacity-60">{getSortIcon('direction')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('leverage')}>
                    {m.leverage()} <span class="text-xs opacity-60">{getSortIcon('leverage')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('enter_at')}>
                    {m.enter_at()}({$displayTimezone}) <span class="text-xs opacity-60">{getSortIcon('enter_at')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('enter_tag')}>
                    {m.enter_tag()} <span class="text-xs opacity-60">{getSortIcon('enter_tag')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('enter_price')}>
                    {m.enter_price()} <span class="text-xs opacity-60">{getSortIcon('enter_price')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('enter_amount')}>
                    {m.enter_amount()} <span class="text-xs opacity-60">{getSortIcon('enter_amount')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('exit_at')}>
                    {m.exit_at()}({$displayTimezone}) <span class="text-xs opacity-60">{getSortIcon('exit_at')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('exit_tag')}>
                    {m.exit_tag()} <span class="text-xs opacity-60">{getSortIcon('exit_tag')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('exit_price')}>
                    {m.exit_price()} <span class="text-xs opacity-60">{getSortIcon('exit_price')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('exit_amount')}>
                    {m.exit_amount()} <span class="text-xs opacity-60">{getSortIcon('exit_amount')}</span>
                  </th>
                  <th class="cursor-pointer hover:bg-base-200" onclick={() => handleSort('profit')}>
                    {m.profit()} <span class="text-xs opacity-60">{getSortIcon('profit')}</span>
                  </th>
                  <th scope="col">{m.bt_analysis()}</th>
                </tr>
              </thead>
              <tbody>
                {#each orders as order}
                  <tr class="hover:bg-base-300 cursor-pointer" onclick={() => onOrderDetail(order)}>
                    <td>{order.symbol}</td>
                    <td>{order.short ? m.short() : m.long()}</td>
                    <td>{order.leverage}x</td>
                    <td>{fmtDateStr(order.enter_at, undefined, $displayTimezone)}</td>
                    <td>{order.enter_tag}</td>
                    <td>{fmtNumber(order.enter?.average||order.enter?.price || 0)}</td>
                    <td>{fmtNumber(order.enter?.filled ||order.enter?.amount || 0)}</td>
                    <td>{fmtDateStr(order.exit_at, undefined, $displayTimezone)}</td>
                    <td>{order.exit_tag}</td>
                    <td>{fmtNumber(order.exit?.average||order.exit?.price || 0)}</td>
                    <td>{fmtNumber(order.exit?.filled ||order.exit?.amount || 0)}</td>
                    <td>{formatNumber(order.profit)}</td>
                    <td>
                      <button class="btn btn-xs btn-ghost" title={m.bt_analysis()} aria-label={m.bt_analysis()}
                        onclick={(event) => { event.stopPropagation(); focusOrder(order); }}>
                        <Icon name="chart-bar" class="size-4" />
                      </button>
                    </td>
                  </tr>
                {/each}
              </tbody>
            </table>
          </div>

          {@render pagination(total, pageSize, currentPage, handlePageChange, handlePageSizeChange)}
        </div>

      {:else if activeTab === 'strat_code'}
        <div class="flex flex-1">
          <div class="w-1/5 border-r border-base-300 flex flex-col p-4">
            <TreeView tree={$treeData} active={treeActive} click={onTreeClick} treeClass="gap-1" />
          </div>
          
          <div class="flex-1">
            <CodeMirror bind:this={editor} {theme} readonly={true} class="h-full" />
          </div>
        </div>

      {:else if activeTab === 'analysis'}
        <SeriesOverlay window={signalWindow} sid={signalWindow ? exsMap?.[signalWindow.symbol]?.id : undefined} />
        <SignalTable taskID={id} focus={focusSignal} canFocus={canFocusSignal}
          onAvailability={value => signalAvailable = value} />
        <div class="my-3">
          {#if signalAvailable}
            <ReportDownload filename={`backtest-${id}-fills`} label={m.research_export_recorded_fills()}
              load={loadRecordedFillsExport} />
            <p class="mt-1 text-xs opacity-75">{m.research_export_recorded_scope()}</p>
          {/if}
        </div>
        <!-- 订单列表区域 -->
        <div class="min-h-[20vh]">
          <div class="p-2 flex flex-wrap justify-between">
            {#each orders as order}
              {@render orderCard(
                order,
                clickOrder === order.id,
                () => onOrderAnalysis(order),
                () => onOrderDetail(order),
                $displayTimezone
              )}
            {/each}
            <!-- 添加占位元素 -->
            {#each Array(10) as _}
              <div class="w-[15em] mr-2 h-0 invisible"></div>
            {/each}
          </div>
          <!-- 分页器 -->
          {@render pagination(total, pageSize, currentPage, handlePageChange, handlePageSizeChange)}
        </div>

      {:else if activeTab === 'logs'}
        <div class="flex min-w-0 flex-1 flex-col gap-3">
          {#if selection}<p class="text-sm opacity-75">{m.research_log_window_basis()}</p>{/if}
          <div class="flex flex-wrap gap-2">
            {#if logStart !== 0 && !logError}
              <button class="btn btn-sm btn-outline" type="button" disabled={loadingLogs}
                onclick={() => loadLogs()}>{m.load_more()}</button>
            {/if}
            {#if isActive(lifecycle) || logError}
              <button class="btn btn-sm btn-ghost" type="button" disabled={loadingLogs}
                onclick={() => loadLogs(true)}>{m.refresh()}</button>
            {/if}
          </div>
          {#if loadingLogs}
            <p role="status">{m.loading()}</p>
          {:else if logError}
            <p class="text-error" role="alert">{m.research_log_error()}</p>
          {:else if logStatus === 'missing'}
            <p role="status">{m.research_log_missing()}</p>
          {:else if logStatus === 'empty'}
            <p role="status">{m.research_log_empty()}</p>
          {:else if selection && !logs}
            <p role="status">{logStart > 0 ? m.research_log_scan_more() :
              datedLogs ? m.research_log_no_match() : m.research_log_no_time()}</p>
          {/if}
          {#if logs}
            <pre class="max-h-[65vh] overflow-auto whitespace-pre-wrap break-all rounded-box bg-base-200 p-4 font-mono text-sm">{formatLogTimes(logs, $displayTimezone)}</pre>
          {/if}
        </div>
      {/if}
    </div>
  </div>

  <!-- 订单详情弹窗 -->
  <InOutOrderDetail bind:show={showOrderModal} order={detailOrder} editable={false}
    lifecycleExchange={exsMap?.[detailOrder?.symbol ?? '']?.exchange ?? ''}
    recordedSignalsOnly={signalAvailable === true} {loadLifecycle} />
  {/if}
</div>
{/if}

{#snippet statCard(title: string, claName: string, value: string | number, desc: string)}
  <div class="stat">
    <div class="stat-title">{title}</div>
    <div class="stat-value {claName}">{value}</div>
    <div class="stat-desc">{desc}</div>
  </div>
{/snippet}

{#snippet infoCard(title: string, content: string)}
  <div class="card bg-base-200">
    <div class="card-body">
      <h3 class="card-title text-sm">{title}</h3>
      <p class="break-all">{content}</p>
    </div>
  </div>
{/snippet}

{#snippet groupTable(groups: GroupData[], columns: TableColumn[])}
  <div class="overflow-x-auto">
    <table class="table">
      <thead>
        <tr>
          {#each columns as col}
            <th>{col.title}</th>
          {/each}
        </tr>
      </thead>
      <tbody>
        {#each groups as group}
          <tr>
            {#each columns as col}
              <td>{col.format ? col.format(group[col.field], group) : group[col.field]}</td>
            {/each}
          </tr>
        {/each}
      </tbody>
    </table>
  </div>
{/snippet}
