<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { getContext, onMount, untrack } from 'svelte';
  import { agentContext, type SetAgentContext } from '$lib/agent/api';
  import { registerFocusTarget } from '$lib/agent/uibus';
  import { pageSelection } from '$lib/agent/context';
  import { page } from '$app/state';
  import { goto } from '$app/navigation';
  import * as m from '$lib/paraglide/messages';
  import { getAccApi, postAccApi } from '$lib/netio';
  import { alerts } from '$lib/stores/alerts';
  import Modal from '$lib/kline/Modal.svelte';
  import { fmtTime as formatTime, parseInputTime } from '$lib/dateutil';
  import { InOutOrderDetail, ExgOrderDetail, ExgPositionDetail } from '$lib/order';
  import type { InOutOrder, BanExgOrder, Position } from '$lib/order';
  import TradeSummary from '$lib/order/TradeSummary.svelte';
  import {fmtAmount, getFirstValid} from "$lib/common";
  import Icon from '$lib/Icon.svelte';
  import { EmptyState, PageHeader, Panel } from '$lib/ui';
  import { acc } from '$lib/dash/store';
  import { watchDashboard } from '$lib/dash/events';
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
  import { diagnosticFailure, linkedOrderDiagnostics, readDiagnostics } from '$lib/dash/diagnostics';
  import { getOps, jobKey, remoteKey, runLiveAction, type JobControl } from '$lib/dash/ops';
  import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
  import { createReceiptSession, operationReceipt, type OperationReceipt } from '$lib/dash/operation-receipt';

  let tabName = $state('bot'); // bot/exchange/position，写入 URL 的 tab 参数
  // 仅用于呈现：区分请求中与空结果
  let fetching = $state(0);
  let banodList = $state<InOutOrder[]>([]);
  let botOrderState = $state<'loading' | 'ready' | 'error'>('loading');
  let orderFailure = $state<'permission' | 'offline' | 'failure'>();
  let exgodList = $state<BanExgOrder[]>([]);
  let exgposList = $state<Position[]>([]);
  let pageSize = $state(15);
  let limitSize = $state(30);
  let currentPage = $state(1);
  let showOdDetail = $state(false);
  let showExOdDetail = $state(false);
  let showExgPosDetail = $state(false);
  let showOpenOrder = $state(false);
  let showCloseExg = $state(false);
  let openingOd = $state(false);
  let closeSubmitting = $state(false);
  const receiptSession = createReceiptSession();
  let profitReceipt = $state<OperationReceipt>();
  let updatedOrders = $state(0);
  let entryReceipt = $state<{ result: OperationReceipt; target: string }>();
  let botCloseReceipt = $state<{ result: OperationReceipt; id: string }>();
  let positionCloseReceipt = $state<{ result: OperationReceipt; symbol: string; side?: string }>();
  let botCloseInTable = $derived(banodList.some(order => String(order.id) === botCloseReceipt?.id));
  let positionCloseInTable = $derived(exgposList.some(pos => pos.symbol === positionCloseReceipt?.symbol && pos.side === positionCloseReceipt?.side));
  let closeRequest = 0;
  let showCloseReview = $state(false);
  let closeReview = $state.raw<{
    account: typeof $acc;
    target: { source: 'bot'; orderId: string } |
      { source: 'position'; symbol: string; side?: string; amount?: number; orderType?: string; price?: number };
    items?: { order_id?: string; symbol: string; side: string; quantity: number | null; notional: number | null; pnl: number | null }[];
    error?: string;
  }>();
  let privateData = $state<'loading' | 'hub' | 'ready' | 'error'>('loading');
  let privateRetry = $state(0);
  let detailExchange = $state('');
  let exFilter = $state('');
  let selectedOrder = $state<InOutOrder|null>(null);
  const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
  $effect(() => {
    setAgentContext?.({ selection: selectedOrder ? pageSelection('order', selectedOrder.id) : undefined });
    return () => setAgentContext?.({});
  });
  // The assistant can point at one order; it opens the detail, nothing else.
  $effect(() => registerFocusTarget('order', async (id) => {
    if (!/^[1-9]\d{0,17}$/.test(id) || !$acc.token) return false;
    const response = await getAccApi('/agent/order', { id });
    if (response.code !== 200 || !response.data) return false;
    selectedOrder = response.data;
    showOdDetail = true;
    return true;
  }));
  let selectedExgOrder = $state<BanExgOrder|null>(null);
  let selectedExgPos = $state<Position|null>(null);
  let pageFirst = $state(0);
  let pageLast = $state(0);
  let pageCursor: number | undefined;
  let orderRequest = 0;
  let pendingOrders: Promise<unknown> | undefined;
  let botQuery: Record<string, any> | undefined;
  let dashboardAccount: typeof $acc | undefined;
  const linked = $derived(readDiagnostics(page.url.searchParams));
  // tab 等无关参数变化时诊断上下文不变，用稳定的键避免筛选被重置或详情被重复打开
  const linkedKey = $derived(JSON.stringify(linked));
  const linkedOrderId = $derived(linked.order_id);
  const urlTab = $derived(typeof window === 'undefined' ? null : page.url.searchParams.get('tab'));
  const tabs = $derived([
    { name: 'bot', label: m.bot_orders() },
    ...($acc.env !== 'dry_run' ? [
      { name: 'exchange', label: m.exchange_orders() },
      { name: 'position', label: m.exchange_positions() }
    ] : [])
  ]);
  // 订单状态：未入场、部分入场、完全入场、部分出场、完全出场、已删除
  const orderStatus = [
    { label: m.no_enter, badge: 'badge-warning' }, { label: m.part_enter, badge: 'badge-warning' },
    { label: m.full_enter, badge: 'badge-success' }, { label: m.part_exit, badge: 'badge-info' },
    { label: m.full_exit, badge: '' }, { label: m.deleted, badge: 'badge-error' }
  ];

  let search = $state({
    status: '',
    symbols: '',
    dirt: '',
    strategy: '',
    startMs: '',
    stopMs: ''
  });

  let canWrite = $state(false);
  let entryJobs = $state<JobControl[]>([]);
  let selectedJob = $state('');
  let entryJob = $derived(entryJobs.find(job => jobKey(job) === selectedJob));
  let entrySide = $state('long');
  let entryType = $state('market');
  let entryCost = $state<number | undefined>();
  let entryLimit = $state<number | undefined>();
  let entryStopLoss = $state<number | undefined>();
  let entryReview = $state(false);
  let entryAttempt: { body: string; key: string } | undefined;

  let closeExgPos = $state({
    symbol: '',
    side: '',
    initAmount: 0,
    amount: 0,
    percent: 100,
    orderType: 'market',
    price: undefined as number | undefined
  });

  function getQuoteCode(symbol: string) {
    const arr = symbol.split('/');
    if (arr.length !== 2) return '';
    let quote = arr[1];
    quote = quote.split('.')[0];
    return quote.split(':')[0];
  }

  async function loadLifecycle(id: number) {
    const account = $acc;
    const result = await getAccApi('/order_lifecycle', { id });
    if (account !== $acc) return [];
    if (result.code !== 200) throw new Error(result.msg);
    return result.events ?? [];
  }

  async function loadTradeSummary() {
    const startMs = parseInputTime(search.startMs);
    const stopMs = parseInputTime(search.stopMs);
    if (Number.isNaN(startMs) || Number.isNaN(stopMs)) return { code: 400, msg: m.invalid_input_time() };
    return getAccApi('/trade_summary', { ...search, source: 'bot', startMs, stopMs });
  }

  async function loadData(page: number) {
    if (tabName !== 'bot' && privateData !== 'ready') return;
    const data: Record<string, any> = {...search};
    data.startMs = parseInputTime(data.startMs);
    data.stopMs = parseInputTime(data.stopMs);
    if (Number.isNaN(data.startMs) || Number.isNaN(data.stopMs)) {
      alerts.error(m.invalid_input_time());
      return;
    }
    data.source = tabName;
    
    if (tabName === 'bot') {
      data.limit = pageSize;
      data.afterId = page === 1 ? undefined
        : page < currentPage ? pageFirst : page > currentPage ? -pageLast : pageCursor;
    } else if (tabName === 'exchange') {
      // exchange和position必须传symbols
      if (!data.symbols) {
        alerts.error(m.symbol_required());
        return;
      }
      data.limit = limitSize;
    }

    await fetchOrders(page, data);
  }

  async function fetchOrders(page: number, data: Record<string, any>, isCurrent = () => true) {
    const account = $acc;
    const request = ++orderRequest;
    const pending = getAccApi('/orders', data);
    pendingOrders = pending;
    let rsp: Awaited<typeof pending>;
    fetching++;
    try {
      rsp = await pending;
    } finally {
      fetching--;
      if (pendingOrders === pending) pendingOrders = undefined;
    }
    if (!isCurrent() || account !== $acc || request !== orderRequest || data.source !== tabName) return;
    if (tabName === 'bot') {
      botOrderState = rsp.code === 200 ? 'ready' : 'error';
      orderFailure = rsp.code === 200 ? undefined : diagnosticFailure(rsp.code, rsp.msg);
    }
    if (rsp.code !== 200) return;
    let res = rsp.data ?? [];
    exFilter = '';

    if (tabName === 'bot') {
      if (res.length === 0 && page > currentPage) return;
      currentPage = page;
      pageCursor = data.afterId;
      botQuery = data;
      banodList = res;
      if (res.length > 0) {
        pageFirst = res[0].id;
        pageLast = res[res.length - 1].id;
      }
    } else if (tabName === 'exchange') {
      if (data.status) {
        const oldNum = res.length;
        res = res.filter((od: any) => od.filled);
        exFilter = m.dashm_filtered_count({ shown: res.length, total: oldNum });
      }
      exgodList = res;
    } else {
      exgposList = res;
    }
  }

  async function refreshBotOrders(isCurrent: () => boolean) {
    if (tabName !== 'bot') return;
    while (pendingOrders && isCurrent() && tabName === 'bot') {
      await pendingOrders.catch(() => {});
    }
    if (isCurrent() && tabName === 'bot') {
      await fetchOrders(currentPage, botQuery ?? { source: 'bot', limit: pageSize }, isCurrent);
    }
  }

  async function previewClose(target: NonNullable<typeof closeReview>['target']) {
    if (!canWrite || closeSubmitting) return;
    const account = $acc;
    const isCurrent = receiptSession.capture();
    const request = ++closeRequest;
    if (target.source === 'bot') botCloseReceipt = undefined;
    else positionCloseReceipt = undefined;
    closeReview = { account, target };
    showCloseReview = true;
    const rsp = await getAccApi('/close_preview', target);
    if (!isCurrent() || request !== closeRequest || account !== $acc || !showCloseReview) return;
    closeReview = rsp.code === 200 && rsp.account === account.account && Array.isArray(rsp.items)
      ? { account, target, items: rsp.items }
      : { account, target, error: rsp.code === 401 || rsp.code === 403
        ? m.u6_receipt_forbidden() : m.wp16_preview_unavailable() };
  }

  async function submitClose() {
    const review = closeReview;
    if (!canWrite || closeSubmitting || !review?.items?.length || review.account !== $acc) return;
    const { source, ...body } = review.target;
    const isCurrent = receiptSession.capture();
    closeSubmitting = true;
    try {
      const rsp = await postAccApi(source === 'bot' ? '/exit_order' : '/close_exg_pos', body);
      if (!isCurrent() || review.account !== $acc) return;
      showCloseReview = false;
      const result = operationReceipt(rsp, true);
      const target = review.target;
      if (target.source === 'bot') botCloseReceipt = { result, id: target.orderId };
      else positionCloseReceipt = { result, symbol: target.symbol, side: target.side };
      if (rsp.code !== 200) return;
      if (source === 'position') showCloseExg = false;
      await loadData(1);
    } finally {
      closeSubmitting = false;
    }
  }

  function onPosAmountChg(percent: number) {
    closeExgPos.amount = parseFloat((closeExgPos.initAmount * percent / 100).toFixed(5));
  }

  function showOrder(idx: number) {
    if (tabName === 'bot') {
      selectedOrder = banodList[idx];
      showOdDetail = true;
    } else if (tabName === 'exchange') {
      selectedExgOrder = exgodList[idx];
      showExOdDetail = true;
    } else if (tabName === 'position') {
      selectedExgPos = exgposList[idx];
      showExgPosDetail = true;
    }
  }

  function clickCloseExgPos(index: number) {
    openClosePos(exgposList[index]);
  }

  function openClosePos(item: Position) {
    closeExgPos = {
      symbol: item.symbol,
      amount: item.contracts,
      side: item.side,
      initAmount: item.contracts,
      percent: 100,
      orderType: 'market',
      price: undefined
    };
    showCloseExg = true;
  }

  function openEntryForm() {
    entryReceipt = undefined;
    selectedJob = entryJobs[0] ? jobKey(entryJobs[0]) : '';
    entryReview = false;
    showOpenOrder = true;
  }

  async function doOpenOrder() {
    if (openingOd || !canWrite || !entryReview || !entryJob || !entryCost) return;
    const { pair, strategy, tf } = entryJob;
    const isCurrent = receiptSession.capture();
    const data = {
      pair, strategy, tf, side: entrySide, cost: entryCost,
      limit: entryType === 'limit' ? entryLimit : undefined,
      stop_loss: entryStopLoss, confirm: true
    };
    const body = JSON.stringify([$acc.url, $acc.account, data]);
    if (entryAttempt?.body !== body) entryAttempt = { body, key: remoteKey() };
    openingOd = true;
    try {
      const rsp = await runLiveAction('force_enter', data, entryAttempt.key);
      if (!isCurrent()) return;
      entryReceipt = { result: operationReceipt(rsp), target: `${pair} · ${tf} · ${strategy}` };
      if (rsp.code !== 200) return;
      entryAttempt = undefined;
      entryCost = undefined;
      entryLimit = undefined;
      entryStopLoss = undefined;
      showOpenOrder = false;
      await loadData(1);
    } finally {
      openingOd = false;
    }
  }

  async function clickCalcProfits() {
    const isCurrent = receiptSession.capture();
    const rsp = await postAccApi('/calc_profits', {});
    if (!isCurrent()) return;
    profitReceipt = operationReceipt(rsp);
    updatedOrders = Number.isSafeInteger(rsp.num) && rsp.num >= 0 ? rsp.num : 0;
    if (rsp.code === 200) await loadData(currentPage);
  }

  function applyTab(name: string) {
    if (name === tabName) return;
    tabName = name;
    // 从其他 tab 回到机器人订单且列表尚未就绪时补一次加载
    if (name === 'bot' && botOrderState !== 'ready' && $acc.token) void loadData(1);
  }

  function setTab(name: string) {
    applyTab(name);
    const url = new URL(page.url.href);
    if (name === 'bot') url.searchParams.delete('tab');
    else url.searchParams.set('tab', name);
    // 同一路由内只换查询参数：不新增历史记录，不重置滚动与焦点
    void goto(url, { replace: true, reset: false });
  }

  // 深链与前进后退：URL 的 tab 参数决定当前 tab；模拟盘只有机器人订单
  $effect(() => {
    const next = (urlTab === 'exchange' || urlTab === 'position') && $acc.env !== 'dry_run' ? urlTab : 'bot';
    untrack(() => applyTab(next));
  });

  function submitSearch() {
    if (tabName !== 'bot' && !search.symbols) {
      alerts.error(m.symbol_required());
      return;
    }
    void loadData(1);
  }

  function fmtTime(ts: number) {
    return formatTime(ts, $displayTimezone);
  }

  function trend(value: number | undefined | null) {
    return !value ? '' : value > 0 ? 'up' : 'down';
  }

  $effect(() => {
    void linkedKey;
    const context = untrack(() => linked);
    untrack(() => {
      search.symbols = context.pair ?? '';
      search.strategy = context.strategy ?? '';
      search.startMs = context.start_ms ? String(context.start_ms) : '';
      search.stopMs = context.end_ms ? String(context.end_ms) : '';
      botQuery = undefined;
      if ($acc.token && tabName === 'bot') void loadData(1);
    });
  });

  $effect(() => {
    const id = linkedOrderId;
    const account = $acc;
    if (!id || !/^[1-9]\d*$/.test(id) || !account.token) return;
    let current = true;
    void getAccApi('/agent/order', { id }).then((response) => {
      if (!current) return;
      if (response.code === 200 && response.data) {
        selectedOrder = response.data;
        showOdDetail = true;
      } else {
        alerts.error(m.agent_order_missing());
      }
    });
    return () => { current = false; };
  });

  $effect(() => {
    const tab = tabName;
    const account = $acc;
    void privateRetry;
    privateData = 'loading';
    if (tab === 'bot' || !account.token || account.env === 'dry_run') return;
    let current = true;
    void checkPrivateData();
    return () => { current = false; };

    async function checkPrivateData() {
      let rsp = await getAccApi('/private_exchange_data');
      if (!current) return;
      if (rsp.code === 404) {
        rsp = await getAccApi('/exec_status');
        if (!current) return;
        privateData = rsp.code === 200 && rsp.mode === 'hub' ? 'hub'
          : rsp.code === 200 || rsp.code === 404 ? 'ready' : 'error';
      } else {
        privateData = rsp.code !== 200 ? 'error' : rsp.hub_credentials_required ? 'hub' : 'ready';
      }
      if (tab === 'position' && privateData === 'ready') void loadData(1);
    }
  });

  $effect(() => {
    if (!showOdDetail || !selectedOrder || !$acc.token) return;
    const symbol = selectedOrder.symbol;
    detailExchange = '';
    let current = true;
    void untrack(() => getAccApi('/exs_map')).then(rsp => {
      if (current && rsp.code === 200) detailExchange = rsp.data?.[symbol]?.exchange ?? '';
    });
    return () => { current = false; };
  });

  onMount(() => {
    const unsubscribeReceipts = acc.subscribe(account => {
      if (!receiptSession.select(account)) return;
      profitReceipt = entryReceipt = botCloseReceipt = positionCloseReceipt = undefined;
      canWrite = false;
      entryAttempt = undefined;
      entryCost = entryLimit = entryStopLoss = undefined;
      showOpenOrder = showCloseReview = showCloseExg = false;
      closeReview = undefined;
    });
    const stop = watchDashboard(['orders', 'jobs'], async (changed, isCurrent) => {
      if (dashboardAccount !== $acc) {
        dashboardAccount = $acc;
        orderRequest++;
        pendingOrders = undefined;
        botQuery = undefined;
        currentPage = 1;
        pageCursor = undefined;
        pageFirst = pageLast = 0;
        banodList = [];
        botOrderState = 'loading';
        exgodList = [];
        exgposList = [];
        canWrite = false;
        entryJobs = [];
        closeRequest++;
        closeReview = undefined;
        showOpenOrder = showOdDetail = showExOdDetail = showExgPosDetail = showCloseExg = showCloseReview = false;
      }
      await Promise.all([
        changed.has('orders') ? refreshBotOrders(isCurrent) : undefined,
        changed.has('jobs') ? getOps().then(rsp => {
          if (!isCurrent()) return;
          canWrite = rsp.code === 200 && rsp.can_write === true;
          entryJobs = rsp.code === 200
            ? (rsp.jobs as JobControl[]).filter(job => job.enabled)
              .sort((a, b) => jobKey(a).localeCompare(jobKey(b)))
            : [];
        }) : undefined
      ]);
    });
    return () => { orderRequest++; receiptSession.select(); unsubscribeReceipts(); stop(); };
  });
</script>

{#snippet orderActions(order: InOutOrder)}
  {#if botCloseReceipt?.id === String(order.id)}
    <div class="min-w-0 flex-1">
      <OperationReceiptView receipt={botCloseReceipt?.result} action={m.close_order()} target={`#${order.id}`} />
    </div>
  {/if}
  {#if canWrite && order.status < 4}
    <button type="button" class="btn btn-sm btn-outline btn-error ml-auto"
      onclick={() => previewClose({source: 'bot', orderId: order.id.toString()})}>
      {m.close_order()}
    </button>
  {/if}
{/snippet}

{#snippet positionActions(pos: Position)}
  <button type="button" class="btn btn-sm btn-outline btn-error ml-auto" onclick={() => openClosePos(pos)}>
    {m.close_position()}
  </button>
{/snippet}

{#snippet skeletonRows()}
  <div class="flex flex-col gap-2.5 px-4 py-4" role="status" aria-label={m.loading()}>
    <span class="skeleton h-4 w-full"></span><span class="skeleton h-4 w-5/6"></span><span class="skeleton h-4 w-2/3"></span>
  </div>
{/snippet}

<!-- 主体内容 -->
<div class="bb-page">
  <PageHeader title={m.order()}>
    {#snippet actions()}
      {#if tabName === 'bot' || privateData === 'ready'}
        {#if tabName === 'bot' && canWrite}
          <button type="button" class="btn btn-sm btn-outline btn-error mr-3"
            onclick={() => previewClose({source: 'bot', orderId: 'all'})}>
            {m.dashm_close_all()}
          </button>
          <button type="button" class="btn btn-sm" onclick={clickCalcProfits}>
            {m.update_profits()}
          </button>
          {#if entryJobs.length > 0}
            <button type="button" class="btn btn-sm btn-primary" onclick={openEntryForm}>
              <Icon name="plus" class="size-4" />{m.open_order()}
            </button>
          {/if}
        {:else if tabName === 'position' && canWrite}
          <button type="button" class="btn btn-sm btn-outline btn-error"
            onclick={() => previewClose({source: 'position', symbol: 'all'})}>
            {m.dashm_close_all()}
          </button>
        {/if}
      {/if}
    {/snippet}
    <div class="flex flex-col gap-2">
      <DiagnosticLinks current="order" selection={{
        pair: search.symbols || undefined, strategy: search.strategy || undefined,
        start_ms: parseInputTime(search.startMs) || undefined, end_ms: parseInputTime(search.stopMs) || undefined
      }} />
      <div class="tabs tabs-border" role="tablist">
        {#each tabs as tab (tab.name)}
          <button type="button" role="tab" class="tab" class:tab-active={tabName === tab.name}
            aria-selected={tabName === tab.name} onclick={() => setTab(tab.name)}>
            {tab.label}
          </button>
        {/each}
      </div>
    </div>
  </PageHeader>

  {#if tabName === 'bot'}
    {#if profitReceipt || (!showOpenOrder && entryReceipt) || (botCloseReceipt && !botCloseInTable)}
      <div class="flex flex-col gap-1">
        <OperationReceiptView receipt={profitReceipt} action={m.update_profits()} success={m.updated_orders({ num: updatedOrders })} />
        <OperationReceiptView receipt={showOpenOrder ? undefined : entryReceipt?.result} action={m.open_order()}
          target={entryReceipt?.target} success={m.live_entry_submitted()} />
        {#if botCloseReceipt && !botCloseInTable}
          <OperationReceiptView receipt={botCloseReceipt.result}
            action={botCloseReceipt.id === 'all' ? m.dashm_close_all() : m.close_order()}
            target={botCloseReceipt.id === 'all' ? undefined : `#${botCloseReceipt.id}`} />
        {/if}
      </div>
    {/if}
  {:else if tabName === 'position' && positionCloseReceipt && !showCloseExg && !positionCloseInTable}
    <OperationReceiptView receipt={positionCloseReceipt.result}
      action={positionCloseReceipt.symbol === 'all' ? m.dashm_close_all() : m.close_position()}
      target={positionCloseReceipt.symbol === 'all' ? undefined
        : `${positionCloseReceipt.symbol} · ${positionCloseReceipt.side === 'short' ? m.short() : m.long()}`} />
  {/if}

  {#if tabName !== 'bot' && privateData !== 'ready'}
    {#if privateData === 'hub'}
      <Panel><EmptyState icon="shield" title={m.wp15_hub_credentials_title()} description={m.exec_hub_credentials()} /></Panel>
    {:else if privateData === 'error'}
      <Panel>
        <EmptyState tone="error" icon="alert" title={m.wp16_private_data_unavailable()}>
          <button type="button" class="btn btn-sm" onclick={() => privateRetry++}>{m.refresh()}</button>
        </EmptyState>
      </Panel>
    {:else if $acc.env !== 'dry_run'}
      <p class="flex items-center gap-2 text-sm bb-muted" role="status">
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
      </p>
    {/if}
  {/if}

  {#if tabName === 'bot'}
    <Panel title={m.bot_orders()} flush>
      {#snippet actions()}
        <form class="bb-toolbar" aria-label={m.dashm_order_filters()} onsubmit={event => { event.preventDefault(); submitSearch(); }}>
          <select class="select select-sm w-28" aria-label={m.status()} bind:value={search.status} onchange={() => loadData(1)}>
            <option value="">{m.any_status()}</option>
            <option value="wait">{m.pos_empty()}</option>
            <option value="open">{m.pos_opened()}</option>
            <option value="his">{m.closed()}</option>
          </select>
          <select class="select select-sm w-28" aria-label={m.side()} bind:value={search.dirt} onchange={() => loadData(1)}>
            <option value="">{m.any_dirt()}</option>
            <option value="long">{m.long()}</option>
            <option value="short">{m.short()}</option>
          </select>
          <input type="text" class="input input-sm w-32" placeholder={m.strategy()} aria-label={m.strategy()} bind:value={search.strategy}/>
          <input type="text" class="input input-sm w-32" placeholder={m.symbol()} aria-label={m.symbol()} bind:value={search.symbols} />
          <input type="text" class="input input-sm w-40" placeholder="YYYYMMDD" aria-label={m.start_time()} inputmode="numeric" autocomplete="off" bind:value={search.startMs} />
          <input type="text" class="input input-sm w-40" placeholder="YYYYMMDD" aria-label={m.end_time()} inputmode="numeric" autocomplete="off" bind:value={search.stopMs} />
          <button type="submit" class="btn btn-ghost btn-sm btn-square" aria-label={m.search()} title={m.search()}>
            <Icon name="search" class="size-4" />
          </button>
        </form>
      {/snippet}

      {#if banodList.length}
        <table class="table table-sm">
          <thead>
            <tr>
              <th>{m.pair()}</th>
              <th>{m.status()}</th>
              <th class="num sm:hidden">{m.profit()}</th>
              <th>{m.enter_time()}</th>
              <th class="num">{m.enter_price()}</th>
              <th class="num">{m.amount()}</th>
              <th>{m.exit_time()}</th>
              <th class="num max-sm:hidden">{m.profit()} / {m.profit_rate()}</th>
              <th class="bb-sticky-end w-0"><span class="sr-only">{m.actions()}</span></th>
            </tr>
          </thead>
          <tbody>
            {#each banodList as order, i}
              {@const status = orderStatus[order.status]}
              <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_noninteractive_element_interactions -->
              <tr class="cursor-pointer" onclick={() => showOrder(i)}>
                <td>
                  <div class="flex items-baseline gap-x-2 whitespace-nowrap max-sm:flex-wrap">
                    <span class="font-medium">{order.symbol}</span>
                    <span class="text-xs bb-muted">{order.short ? m.short() : m.long()} {order.leverage}x</span>
                  </div>
                  <div class="max-w-60 truncate text-xs bb-subtle max-sm:max-w-36" title={`#${order.id} · ${order.timeframe} · ${order.strategy}`}>
                    #{order.id} · {order.timeframe} · {order.strategy}
                  </div>
                </td>
                <td>
                  {#if status}<span class="badge badge-soft badge-sm whitespace-nowrap {status.badge}">{status.label()}</span>{:else}{order.status}{/if}
                </td>
                <!-- 手机宽度下盈亏紧跟状态列，不必横向滚动 -->
                <td class="num sm:hidden">
                  <div class={trend(order.profit)}>{fmtAmount(order.profit, 4, 2)}</div>
                  <div class="text-xs {trend(order.profit_rate)}">{order.profit_rate == null ? '-' : (order.profit_rate * 100).toFixed(2) + '%'}</div>
                </td>
                <td>
                  <div class="whitespace-nowrap">{fmtTime(getFirstValid([order.enter?.update_at, order.enter?.create_at, order.enter_at]))}</div>
                  <div class="max-w-44 truncate text-xs bb-subtle" title={order.enter_tag}>{order.enter_tag || '-'}</div>
                </td>
                <td class="num">{fmtAmount(getFirstValid([order.enter?.average, order.enter?.price, order.init_price]))}</td>
                <td class="num">{fmtAmount(getFirstValid([order.enter?.amount, 0]))}</td>
                <td>
                  <div class="whitespace-nowrap">{fmtTime(getFirstValid([order.exit?.update_at, order.exit?.create_at, order.exit_at]))}</div>
                  {#if order.exit_tag}<div class="max-w-44 truncate text-xs bb-subtle" title={order.exit_tag}>{order.exit_tag}</div>{/if}
                </td>
                <td class="num max-sm:hidden">
                  <div class={trend(order.profit)}>{fmtAmount(order.profit, 4, 2)}</div>
                  <div class="text-xs {trend(order.profit_rate)}">{order.profit_rate == null ? '-' : (order.profit_rate * 100).toFixed(2) + '%'}</div>
                </td>
                <td class="bb-sticky-end cursor-default text-right" onclick={event => event.stopPropagation()}>
                  <div class="bb-actions2">
                    <button type="button" class="btn btn-ghost btn-xs" onclick={() => showOrder(i)}>
                      {m.details()}
                    </button>
                    {#if canWrite && order.status < 4}
                      <button type="button" class="btn btn-ghost btn-xs text-error"
                        onclick={() => previewClose({source: 'bot', orderId: order.id.toString()})}>
                        {m.close_order()}
                      </button>
                    {:else}
                      <span aria-hidden="true"></span>
                    {/if}
                  </div>
                  {#if botCloseReceipt?.id === String(order.id)}
                    <div class="min-w-48 text-left">
                      <OperationReceiptView receipt={botCloseReceipt?.result} action={m.close_order()} />
                    </div>
                  {/if}
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      {:else if botOrderState === 'loading'}
        {@render skeletonRows()}
      {:else if orderFailure}
        <div class="px-4 py-6"><DiagnosticError state={orderFailure} /></div>
      {:else}
        <EmptyState icon="number-list" title={m.dashm_orders_empty_title()} description={m.dashm_orders_empty_desc()} />
      {/if}

      <div class="flex flex-wrap items-center gap-2 border-t border-base-300 px-3 py-2">
        <select class="select select-sm w-32" aria-label={m.page_size()} bind:value={pageSize} onchange={() => loadData(1)}>
          <option value={10}>10 / {m.page()}</option>
          <option value={15}>15 / {m.page()}</option>
          <option value={20}>20 / {m.page()}</option>
          <option value={30}>30 / {m.page()}</option>
          <option value={50}>50 / {m.page()}</option>
        </select>
        {#if fetching}<span class="loading loading-spinner loading-xs bb-subtle" aria-hidden="true"></span>{/if}
        <span class="ml-auto text-xs bb-subtle">{$displayTimezone} · {m.dashm_page_n({ page: currentPage })}</span>
        <div class="join">
          <button type="button" class="join-item btn btn-sm" disabled={currentPage === 1} onclick={() => loadData(currentPage - 1)}>
            {m.prev_page()}
          </button>
          <button type="button" class="join-item btn btn-sm" disabled={!banodList.length} onclick={() => loadData(currentPage + 1)}>
            {m.next_page()}
          </button>
        </div>
      </div>
    </Panel>

    {#key JSON.stringify([$acc.account, $acc.url, search])}
      <TradeSummary request={loadTradeSummary} />
    {/key}
  {:else if tabName === 'exchange' && $acc.env !== 'dry_run' && privateData === 'ready'}
    <Panel title={m.exchange_orders()} count={exgodList.length || undefined} flush>
      {#snippet actions()}
        <form class="bb-toolbar" aria-label={m.dashm_order_filters()} onsubmit={event => { event.preventDefault(); submitSearch(); }}>
          {#if exFilter}<span class="text-xs text-info">{exFilter}</span>{/if}
          <select class="select select-sm w-28" aria-label={m.side()} bind:value={search.dirt}>
            <option value="">{m.any_dirt()}</option>
            <option value="long">{m.long()}</option>
            <option value="short">{m.short()}</option>
          </select>
          <input type="text" class="input input-sm w-36" placeholder={m.symbol()} aria-label={m.symbol()} bind:value={search.symbols} required />
          <input type="text" class="input input-sm w-40" placeholder="YYYYMMDD" aria-label={m.start_time()} inputmode="numeric" autocomplete="off" bind:value={search.startMs} />
          <input type="number" class="input input-sm w-24" placeholder={m.limit()} aria-label={m.limit()} bind:value={limitSize} />
          <button type="submit" class="btn btn-sm" disabled={fetching > 0}>
            {#if fetching}
              <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
            {:else}
              <Icon name="search" class="size-4" />
            {/if}
            {m.search()}
          </button>
        </form>
      {/snippet}

      {#if exgodList.length}
        <table class="table table-sm">
          <thead>
            <tr>
              <th>{m.order_id()}</th>
              <th>{m.client_id()}</th>
              <th>{m.pair()}</th>
              <th>{m.time()}</th>
              <th>{m.side()}</th>
              <th>{m.position_type()}</th>
              <th class="num">{m.price()}</th>
              <th class="num">{m.amount()}</th>
              <th>{m.status()}</th>
              <th class="bb-sticky-end w-0"><span class="sr-only">{m.actions()}</span></th>
            </tr>
          </thead>
          <tbody>
            {#each exgodList as order, i}
              <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_noninteractive_element_interactions -->
              <tr class="cursor-pointer" onclick={() => showOrder(i)}>
                <td class="font-mono text-xs">{order.id}</td>
                <td class="max-w-56 truncate font-mono text-xs" title={order.clientOrderId}>{order.clientOrderId}</td>
                <td class="font-medium whitespace-nowrap">{order.symbol}</td>
                <td class="whitespace-nowrap">{fmtTime(order.timestamp)}</td>
                <td>{order.positionSide.toLowerCase() === 'long' ? m.long() : m.short()}</td>
                <td>{order.reduceOnly ? m.close_position() : m.open_position()}</td>
                <td class="num">{fmtAmount(order.average || order.price || null)}</td>
                <td class="num">{fmtAmount(order.amount)}</td>
                <td><span class="badge badge-soft badge-sm">{order.status}</span></td>
                <td class="bb-sticky-end cursor-default text-right" onclick={event => event.stopPropagation()}>
                  <div class="bb-actions2">
                    <button type="button" class="btn btn-ghost btn-xs" onclick={() => showOrder(i)}>
                      {m.details()}
                    </button>
                    <span aria-hidden="true"></span>
                  </div>
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      {:else if fetching}
        {@render skeletonRows()}
      {:else}
        <EmptyState icon="search" title={m.dashm_exg_hint_title()} description={m.dashm_exg_hint_desc()} />
      {/if}
    </Panel>
  {:else if tabName === 'position' && $acc.env !== 'dry_run' && privateData === 'ready'}
    <Panel title={m.exchange_positions()} count={exgposList.length || undefined} flush>
      {#snippet actions()}
        <button type="button" class="btn btn-ghost btn-sm" disabled={fetching > 0} onclick={() => loadData(1)}>
          {#if fetching}
            <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
          {:else}
            <Icon name="refresh" class="size-4" />
          {/if}
          {m.refresh()}
        </button>
      {/snippet}

      {#if exgposList.length}
        <table class="table table-sm">
          <thead>
            <tr>
              <th>{m.pair()}</th>
              <th>{m.side()}</th>
              <th class="num">{m.amount()}</th>
              <th class="num">{m.entry_price()}</th>
              <th class="num">{m.mark_price()}</th>
              <th class="num">{m.liquidation_price()}</th>
              <th class="num">{m.notional()}</th>
              <th class="num">{m.leverage()}</th>
              <th class="num">{m.unrealized_pnl()}</th>
              <th>{m.margin_mode()}</th>
              <th>{m.time()}</th>
              <th class="bb-sticky-end w-0"><span class="sr-only">{m.actions()}</span></th>
            </tr>
          </thead>
          <tbody>
            {#each exgposList as pos, i}
              <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_noninteractive_element_interactions -->
              <tr class="cursor-pointer" onclick={() => showOrder(i)}>
                <td class="font-medium whitespace-nowrap">{pos.symbol}</td>
                <td>{pos.side === 'long' ? m.long() : m.short()}</td>
                <td class="num">{fmtAmount(pos.contracts)}</td>
                <td class="num">{fmtAmount(pos.entryPrice)}</td>
                <td class="num">{fmtAmount(pos.markPrice)}</td>
                <td class="num">{fmtAmount(pos.liquidationPrice || null)}</td>
                <td class="num">{fmtAmount(pos.notional, 2, 2)}</td>
                <td class="num">{pos.leverage}x</td>
                <td class="num {trend(pos.unrealizedPnl)}">{fmtAmount(pos.unrealizedPnl, 4, 2)}</td>
                <td>{pos.marginMode}</td>
                <td class="whitespace-nowrap">{fmtTime(pos.timestamp)}</td>
                <td class="bb-sticky-end cursor-default text-right" onclick={event => event.stopPropagation()}>
                  <div class="bb-actions2">
                    <button type="button" class="btn btn-ghost btn-xs" onclick={() => showOrder(i)}>
                      {m.details()}
                    </button>
                    {#if canWrite}
                      <button type="button" class="btn btn-ghost btn-xs text-error" onclick={() => clickCloseExgPos(i)}>
                        {m.close_position()}
                      </button>
                    {:else}
                      <span aria-hidden="true"></span>
                    {/if}
                  </div>
                  {#if !showCloseExg && positionCloseReceipt?.symbol === pos.symbol && positionCloseReceipt?.side === pos.side}
                    <div class="min-w-48 text-left">
                      <OperationReceiptView receipt={positionCloseReceipt?.result} action={m.close_position()} />
                    </div>
                  {/if}
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      {:else if fetching}
        {@render skeletonRows()}
      {:else}
        <EmptyState icon="table" title={m.dashm_pos_empty_title()} description={m.dashm_pos_empty_desc()} />
      {/if}
    </Panel>
  {/if}
</div>

<!-- 详情抽屉 -->
<InOutOrderDetail bind:show={showOdDetail} order={selectedOrder} editable={(selectedOrder?.status ?? 0) < 4 }
  lifecycleExchange={detailExchange} {loadLifecycle}
  actions={selectedOrder && ((canWrite && selectedOrder.status < 4) || botCloseReceipt?.id === String(selectedOrder.id)) ? orderActions : undefined}>
  {#snippet diagnostics(order)}
    <DiagnosticLinks current="order" selection={linkedOrderDiagnostics(order, linked)} />
  {/snippet}
</InOutOrderDetail>
{#if $acc.env !== 'dry_run'}
  <ExgOrderDetail bind:show={showExOdDetail} order={selectedExgOrder} />
  <ExgPositionDetail bind:show={showExgPosDetail} pos={selectedExgPos} actions={canWrite ? positionActions : undefined} />
{/if}

<Modal title={entryReview ? m.live_review_entry() : m.open_order()} bind:show={showOpenOrder} width={560} buttons={[]}>
  {#if entryReview && entryJob}
    <dl class="bb-dl">
      <dt>{m.live_account()}</dt>
      <dd>
        <span class="font-medium">{$acc.account}</span>
        {#if $acc.env}
          <span class="badge badge-soft badge-sm ml-1 {$acc.env === 'dry_run' ? '' : 'badge-error'}">{$acc.env === 'dry_run' ? m.env_dry_run() : m.env_prod()}</span>
        {/if}
      </dd>
      <dt>{m.strat_job()}</dt><dd>{entryJob.pair} · {entryJob.tf} · {entryJob.strategy}</dd>
      <dt>{m.side()}</dt><dd>{entrySide === 'long' ? m.long() : m.short()}</dd>
      <dt>{m.enter_cost()}</dt><dd>{entryCost} {getQuoteCode(entryJob.pair)}</dd>
      <dt>{m.order_type()}</dt><dd>{entryType === 'limit' ? `${m.limit_order()} · ${entryLimit}` : m.market_order()}</dd>
      {#if entryStopLoss}
        <dt>{m.stop_loss_price()}</dt><dd>{entryStopLoss}</dd>
      {/if}
    </dl>
    <div class="mt-3">
      <OperationReceiptView receipt={entryReceipt?.result} action={m.open_order()} success={m.live_entry_submitted()} />
    </div>
    <div class="mt-4 flex justify-end gap-2">
      <button class="btn btn-sm btn-ghost" disabled={openingOd} onclick={() => entryReview = false}>{m.edit()}</button>
      <button class="btn btn-sm btn-primary" disabled={openingOd} onclick={doOpenOrder}>
        {#if openingOd}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
        {m.confirm()}
      </button>
    </div>
  {:else}
    <form class="grid gap-x-4 gap-y-3 sm:grid-cols-2" onsubmit={event => {
      event.preventDefault();
      if (entryJob && entryCost && (entryType !== 'limit' || entryLimit)) entryReview = true;
    }}>
      <label class="flex flex-col gap-1 text-sm sm:col-span-2">
        <span class="bb-muted">{m.strat_job()}</span>
        <select class="select select-sm w-full" bind:value={selectedJob} required>
          {#each entryJobs as job (jobKey(job))}
            <option value={jobKey(job)}>{job.pair} · {job.tf} · {job.strategy}</option>
          {/each}
        </select>
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="bb-muted">{m.side()}</span>
        <select class="select select-sm w-full" bind:value={entrySide}>
          <option value="long">{m.long()}</option>
          <option value="short">{m.short()}</option>
        </select>
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="bb-muted">{m.enter_cost()} {entryJob ? getQuoteCode(entryJob.pair) : ''}</span>
        <input class="input input-sm w-full" type="number" min="0.00000001" step="any" bind:value={entryCost} required />
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="bb-muted">{m.order_type()}</span>
        <select class="select select-sm w-full" bind:value={entryType}>
          <option value="market">{m.market_order()}</option>
          <option value="limit">{m.limit_order()}</option>
        </select>
      </label>
      {#if entryType === 'limit'}
        <label class="flex flex-col gap-1 text-sm">
          <span class="bb-muted">{m.price()}</span>
          <input class="input input-sm w-full" type="number" min="0.00000001" step="any" bind:value={entryLimit} required />
        </label>
      {/if}
      <label class="flex flex-col gap-1 text-sm">
        <span class="bb-muted">{m.stop_loss_price()}</span>
        <input class="input input-sm w-full" type="number" min="0.00000001" step="any" bind:value={entryStopLoss} />
      </label>
      <div class="flex justify-end sm:col-span-2">
        <button type="submit" class="btn btn-sm btn-primary" disabled={openingOd}>{m.live_review_entry()}</button>
      </div>
    </form>
  {/if}
</Modal>

{#if $acc.env !== 'dry_run' && !showCloseReview}
  <Modal title={m.close_position()} bind:show={showCloseExg} width={480} buttons={[]}>
    <div class="flex flex-col gap-3">
      <dl class="bb-dl">
        <dt>{m.pair()}</dt>
        <dd><span class="font-medium">{closeExgPos.symbol}</span> · {closeExgPos.side === 'short' ? m.short() : m.long()}</dd>
        <dt>{m.hold_pos()}</dt><dd>{closeExgPos.initAmount}</dd>
      </dl>
      <input id="symbol" type="hidden" value={closeExgPos.symbol} />

      <label class="flex flex-col gap-1 text-sm" for="amount">
        <span class="bb-muted">{m.close_amount()}</span>
        <input id="amount" type="number" class="input input-sm w-full" bind:value={closeExgPos.amount} step="0.00000001" />
      </label>

      <label class="flex flex-col gap-1 text-sm" for="percent">
        <span class="bb-muted tabular-nums">{closeExgPos.percent}%</span>
        <input id="percent" type="range" min="0" max="100" class="range range-primary range-sm w-full" bind:value={closeExgPos.percent}
          onchange={() => onPosAmountChg(closeExgPos.percent)} />
      </label>

      <fieldset class="flex flex-col gap-1 text-sm">
        <legend class="bb-muted mb-1">{m.order_type()}</legend>
        <div class="flex gap-5">
          <label class="flex cursor-pointer items-center gap-2">
            <input type="radio" class="radio radio-sm" bind:group={closeExgPos.orderType} value="market" />
            <span>{m.market_order()}</span>
          </label>
          <label class="flex cursor-pointer items-center gap-2">
            <input type="radio" class="radio radio-sm" bind:group={closeExgPos.orderType} value="limit" />
            <span>{m.limit_order()}</span>
          </label>
        </div>
      </fieldset>

      {#if closeExgPos.orderType === 'limit'}
        <label class="flex flex-col gap-1 text-sm" for="limitPrice">
          <span class="bb-muted">{m.price()}</span>
          <input id="limitPrice" type="number" class="input input-sm w-full" bind:value={closeExgPos.price} step="0.00000001" />
        </label>
      {/if}

      {#if positionCloseReceipt?.symbol === closeExgPos.symbol && positionCloseReceipt?.side === closeExgPos.side}
        <OperationReceiptView receipt={positionCloseReceipt?.result} action={m.close_position()} />
      {/if}
      <div class="mt-1 flex justify-end gap-2">
        <button type="button" class="btn btn-sm btn-ghost" onclick={() => showCloseExg = false}>{m.cancel()}</button>
        <button
          type="button"
          class="btn btn-sm btn-outline btn-error"
          disabled={!closeExgPos.symbol || !(closeExgPos.amount > 0) || (closeExgPos.orderType === 'limit' && !closeExgPos.price)}
          onclick={() => previewClose({
            source: 'position', symbol: closeExgPos.symbol, side: closeExgPos.side,
            amount: closeExgPos.amount, orderType: closeExgPos.orderType, price: closeExgPos.price
          })}
        >
          {m.wp16_close_preview()}
        </button>
      </div>
    </div>
  </Modal>
{/if}

<Modal title={m.wp16_close_preview()} bind:show={showCloseReview} width={720} buttons={[]}>
  {#if closeReview && closeReview.account === $acc}
    {@const target = closeReview.target}
    <div class="flex flex-col gap-3">
      <dl class="bb-dl">
        <dt>{m.live_account()}</dt>
        <dd>
          <strong>{closeReview.account.account}</strong>
          {#if closeReview.account.env}
            <span class="badge badge-soft badge-sm ml-1 {closeReview.account.env === 'dry_run' ? '' : 'badge-error'}">{closeReview.account.env === 'dry_run' ? m.env_dry_run() : m.env_prod()}</span>
          {/if}
        </dd>
        {#if (target.source === 'bot' && target.orderId === 'all') || (target.source === 'position' && target.symbol === 'all')}
          <dt>{m.dashm_close_scope()}</dt><dd><strong class="text-error">{m.dashm_close_all()}</strong></dd>
        {/if}
        {#if target.source === 'position' && target.symbol !== 'all'}
          <dt>{m.order_type()}</dt>
          <dd><strong>{target.orderType === 'limit' ? `${m.limit_order()} · ${target.price}` : m.market_order()}</strong></dd>
        {/if}
      </dl>
      {#if closeReview.error}
        <p class="text-error text-sm" role="alert">{closeReview.error}</p>
      {:else if !closeReview.items}
        <p class="flex items-center gap-2 text-sm bb-muted" role="status">
          <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
        </p>
      {:else if !closeReview.items.length}
        <p class="text-sm bb-muted" role="status">{m.wp16_no_close_items()}</p>
      {:else}
        <div class="max-h-80 overflow-auto rounded-md border border-base-300">
          <table class="table table-sm table-pin-rows">
            <thead>
              <tr>
                <th>{m.symbol()}</th>
                <th>{m.side()}</th>
                <th class="num">{m.amount()}</th>
                <th class="num">{m.notional()}</th>
                <th class="num">{m.wp16_estimated_pnl()}</th>
              </tr>
            </thead>
            <tbody>
              {#each closeReview.items as row}
                <tr>
                  <th scope="row" class="whitespace-nowrap font-medium normal-case text-base-content">
                    {row.symbol} {#if row.order_id}<span class="bb-subtle font-normal">#{row.order_id}</span>{/if}
                  </th>
                  <td>{row.side === 'short' ? m.short() : m.long()}</td>
                  <td class="num">{fmtAmount(row.quantity)}</td>
                  <td class="num">{fmtAmount(row.notional, 2, 2)}</td>
                  <td class="num {trend(row.pnl)}">{fmtAmount(row.pnl, 4, 2)}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
        <p class="text-xs bb-subtle">{m.wp16_close_preview_basis()}</p>
      {/if}
      <div class="flex justify-end gap-2">
        <button class="btn btn-sm btn-ghost" disabled={closeSubmitting} onclick={() => showCloseReview = false}>{m.cancel()}</button>
        <button class="btn btn-sm btn-error" disabled={closeSubmitting || !canWrite || !closeReview.items?.length} onclick={submitClose}>
          {#if closeSubmitting}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
          {closeSubmitting ? m.loading() : m.dashm_close_confirm({ count: closeReview.items?.length ?? 0 })}
        </button>
      </div>
    </div>
  {/if}
</Modal>
