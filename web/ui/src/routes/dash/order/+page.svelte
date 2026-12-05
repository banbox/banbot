<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { onMount, untrack } from 'svelte';
  import { page } from '$app/state';
  import * as m from '$lib/paraglide/messages';
  import { getAccApi, postAccApi } from '$lib/netio';
  import { alerts } from '$lib/stores/alerts';
  import Modal from '$lib/kline/Modal.svelte';
  import { fmtDateStr, parseInputTime } from '$lib/dateutil';
  import { InOutOrderDetail, ExgOrderDetail, ExgPositionDetail } from '$lib/order';
  import type { InOutOrder, BanExgOrder, Position } from '$lib/order';
  import TradeSummary from '$lib/order/TradeSummary.svelte';
  import {getFirstValid} from "$lib/common";
  import { pagination } from '$lib/Snippets.svelte';
  import { acc } from '$lib/dash/store';
  import { watchDashboard } from '$lib/dash/events';
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
  import { diagnosticFailure, linkedOrderDiagnostics, readDiagnostics } from '$lib/dash/diagnostics';
  import { getOps, jobKey, remoteKey, runLiveAction, type JobControl } from '$lib/dash/ops';
  import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
  import { createReceiptSession, operationReceipt, type OperationReceipt } from '$lib/dash/operation-receipt';

  let tabName = $state('bot'); // bot/exchange/position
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
    try {
      rsp = await pending;
    } finally {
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
        exFilter = `已筛选：${res.length}/${oldNum}`;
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
    const item = exgposList[index];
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

  $effect(() => {
    const context = linked;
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
    const id = linked.order_id;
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

<!-- 主体内容 -->
<div class="bg-base-100 p-4 min-h-[600px] border border-base-200">
  <div class="flex flex-col gap-4">
    <DiagnosticLinks current="order" selection={{
      pair: search.symbols || undefined, strategy: search.strategy || undefined,
      start_ms: parseInputTime(search.startMs) || undefined, end_ms: parseInputTime(search.stopMs) || undefined
    }} />
    <!-- Tab Menu -->
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="tabs tabs-boxed max-w-full bg-base-200/50 p-1 rounded-md">
        <button
          class="tab tab-sm transition-all duration-200 px-4 {tabName === 'bot' ? 'tab-active bg-primary/90 text-primary-content' : 'hover:bg-base-300'}"
          onclick={() => tabName = 'bot'}
        >
          {m.bot_orders()}
        </button>
        {#if $acc.env !== 'dry_run'}
          <button
            class="tab tab-sm transition-all duration-200 px-4 {tabName === 'exchange' ? 'tab-active bg-primary/90 text-primary-content' : 'hover:bg-base-300'}"
            onclick={() => tabName = 'exchange'}
          >
            {m.exchange_orders()}
          </button>
          <button
            class="tab tab-sm transition-all duration-200 px-4 {tabName === 'position' ? 'tab-active bg-primary/90 text-primary-content' : 'hover:bg-base-300'}"
            onclick={() => tabName = 'position'}
          >
            {m.exchange_positions()}
          </button>
        {/if}
      </div>

      {#if tabName === 'bot' || privateData === 'ready'}
      <div class="flex flex-wrap items-center gap-2">
        <!-- 添加每页大小控制 -->
        <select 
          class="select select-sm focus:outline-none w-36 text-sm"
          bind:value={pageSize}
          onchange={() => loadData(1)}
        >
          <option value={10}>10 / {m.page()}</option>
          <option value={15}>15 / {m.page()}</option>
          <option value={20}>20 / {m.page()}</option>
          <option value={30}>30 / {m.page()}</option>
          <option value={50}>50 / {m.page()}</option>
        </select>

        <!-- 现有的操作按钮 -->
        {#if tabName === 'bot' && canWrite}
          <button class="btn btn-sm bg-primary/90 hover:bg-primary text-primary-content border-none" onclick={clickCalcProfits}>
            {m.update_profits()}
          </button>
          {#if entryJobs.length > 0}
            <button class="btn btn-sm btn-primary" onclick={openEntryForm}>{m.open_order()}</button>
          {/if}
          <button class="btn btn-sm bg-error/90 hover:bg-error text-error-content border-none" onclick={() => previewClose({source: 'bot', orderId: 'all'})}>
            {m.close_all()}
          </button>
        {:else if tabName === 'position'}
          <button class="btn btn-sm bg-primary/90 hover:bg-primary text-primary-content border-none" onclick={() => loadData(1)}>
            {m.refresh()}
          </button>
          {#if canWrite}
            <button class="btn btn-sm bg-error/90 hover:bg-error text-error-content border-none" onclick={() => previewClose({source: 'position', symbol: 'all'})}>
              {m.close_all()}
            </button>
          {/if}
        {/if}
      </div>
      {/if}
    </div>
    <div class="space-y-1">
      {#if tabName === 'bot'}
        <OperationReceiptView receipt={profitReceipt} action={m.update_profits()} success={m.updated_orders({ num: updatedOrders })} />
        <OperationReceiptView receipt={showOpenOrder ? undefined : entryReceipt?.result} action={m.open_order()}
          target={entryReceipt?.target} success={m.live_entry_submitted()} />
        {#if botCloseReceipt && !botCloseInTable}
          <OperationReceiptView receipt={botCloseReceipt.result}
            action={botCloseReceipt.id === 'all' ? m.close_all() : m.close_order()}
            target={botCloseReceipt.id === 'all' ? undefined : `#${botCloseReceipt.id}`} />
        {/if}
      {:else if tabName === 'position' && positionCloseReceipt && !showCloseExg && !positionCloseInTable}
        <OperationReceiptView receipt={positionCloseReceipt.result}
          action={positionCloseReceipt.symbol === 'all' ? m.close_all() : m.close_position()}
          target={positionCloseReceipt.symbol === 'all' ? undefined
            : `${positionCloseReceipt.symbol} · ${positionCloseReceipt.side === 'short' ? m.short() : m.long()}`} />
      {/if}
    </div>

    {#if tabName !== 'bot' && privateData !== 'ready'}
      {#if privateData === 'hub'}
        <p role="status" class="max-w-prose text-sm">{m.exec_hub_credentials()}</p>
      {:else if privateData === 'error'}
        <div class="flex items-center gap-2">
          <p role="alert" class="text-sm">{m.wp16_private_data_unavailable()}</p>
          <button class="btn btn-sm" onclick={() => privateRetry++}>{m.refresh()}</button>
        </div>
      {:else if $acc.env !== 'dry_run'}
        <p role="status" class="text-sm">{m.loading()}</p>
      {/if}
    {/if}

    <!-- Search Form -->
    {#if tabName === 'bot' || (tabName === 'exchange' && privateData === 'ready')}
      <div class="flex flex-wrap gap-4">
        {#if tabName === 'bot'}
          <select class="select select-sm focus:outline-none text-sm w-24" bind:value={search.status}>
            <option value="">{m.any_status()}</option>
            <option value="wait">{m.pos_empty()}</option>
            <option value="open">{m.pos_opened()}</option>
            <option value="his">{m.closed()}</option>
          </select>
        {/if}
        <select class="select select-sm focus:outline-none text-sm w-24" bind:value={search.dirt}>
          <option value="">{m.any_dirt()}</option>
          <option value="long">{m.long()}</option>
          <option value="short">{m.short()}</option>
        </select>

        {#if tabName === 'bot'}
        <input type="text" class="input input-sm focus:outline-none text-sm font-mono w-36" placeholder={m.strategy()} bind:value={search.strategy}/>
        {/if}

        <input type="text" class="input input-sm focus:outline-none text-sm font-mono w-36" placeholder={m.symbol()} bind:value={search.symbols}
          required={tabName !== 'bot'} />

        <input type="text" class="input input-sm focus:outline-none text-sm font-mono w-48" placeholder="20231012" bind:value={search.startMs} />

        {#if tabName === 'bot'}
          <input type="text" class="input input-sm focus:outline-none text-sm font-mono w-48" placeholder="20231012" bind:value={search.stopMs} />
        {:else}
          <input type="number" class="input input-sm focus:outline-none text-sm font-mono w-24" placeholder="limit" bind:value={limitSize} />
        {/if}

        <button 
          class="btn btn-sm bg-primary/90 hover:bg-primary text-primary-content border-none" 
          onclick={() => {
            if (tabName !== 'bot' && !search.symbols) {
              alerts.error(m.symbol_required());
              return;
            }
            loadData(1);
          }}
        >
          {m.search()}
        </button>

        {#if exFilter}
          <span class="text-info">{exFilter}</span>
        {/if}
      </div>
    {/if}

    {#if tabName === 'bot'}
      {#key JSON.stringify([$acc.account, $acc.url, search])}
        <TradeSummary request={loadTradeSummary} />
      {/key}
    {/if}

    <!-- Data Tables -->
    <div class="overflow-x-auto">
      {#if tabName === 'bot'}
        <table class="table table-sm">
          <thead>
            <tr>
              <th class="bg-base-200/30 font-medium text-sm">ID</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.pair()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.basic()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.enter_time()}({$displayTimezone})</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.enter_tag()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.enter_price()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.amount()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.exit_time()}({$displayTimezone})</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.exit_tag()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.profit()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.actions()}</th>
            </tr>
          </thead>
          <tbody>
            {#each banodList as order, i}
              <tr class="hover:bg-base-200/50 transition-colors">
                <td class="text-sm font-mono">{order.id}</td>
                <td class="text-sm font-mono">{order.symbol}</td>
                <td>{order.timeframe}/{order.short ? m.short() : m.long()}/{order.leverage}</td>
                <td class="text-sm">{fmtDateStr(getFirstValid([order.enter?.update_at, order.enter?.create_at, order.enter_at]), undefined, $displayTimezone)}</td>
                <td>{order.strategy}:{order.enter_tag}</td>
                <td>{getFirstValid([order.enter?.average, order.enter?.price, order.init_price]).toFixed(7)}</td>
                <td>{getFirstValid([order.enter?.amount, 0]).toFixed(7)}</td>
                <td class="text-sm">{fmtDateStr(getFirstValid([order.exit?.update_at, order.exit?.create_at, order.exit_at]), undefined, $displayTimezone)}</td>
                <td>{order.exit_tag}</td>
                <td>{order.profit.toFixed(5)}</td>
                <td>
                  <div class="flex gap-2">
                    <button class="btn btn-xs bg-primary/90 hover:bg-primary text-primary-content border-none" onclick={() => showOrder(i)}>
                      {m.view()}
                    </button>
                    {#if canWrite && order.status < 4}
                      <button class="btn btn-xs bg-error/90 hover:bg-error text-error-content border-none" onclick={() => previewClose({source: 'bot', orderId: order.id.toString()})}>
                        {m.close_order()}
                      </button>
                    {/if}
                  </div>
                  {#if botCloseReceipt?.id === String(order.id)}
                    <OperationReceiptView receipt={botCloseReceipt?.result} action={m.close_order()} />
                  {/if}
                </td>
              </tr>
            {:else}
              <tr><td colspan="11" class="text-center" role="status">
                {#if botOrderState === 'loading'}{m.loading()}
                {:else if orderFailure}<DiagnosticError state={orderFailure} />
                {:else}{m.no_data()}{/if}
              </td></tr>
            {/each}
          </tbody>
        </table>
      {:else if tabName === 'exchange' && $acc.env !== 'dry_run' && privateData === 'ready'}
        <table class="table table-sm">
          <thead>
            <tr>
              <th class="bg-base-200/30 font-medium text-sm">{m.order_id()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.client_id()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.pair()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.time()}({$displayTimezone})</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.side()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.position_type()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.price()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.amount()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.status()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.actions()}</th>
            </tr>
          </thead>
          <tbody>
            {#each exgodList as order, i}
              <tr class="hover:bg-base-200/50 transition-colors">
                <td>{order.id}</td>
                <td>{order.clientOrderId}</td>
                <td>{order.symbol}</td>
                <td>{fmtDateStr(order.timestamp, undefined, $displayTimezone)}</td>
                <td>{order.positionSide.toLowerCase() === 'long' ? m.long() : m.short()}</td>
                <td>{order.reduceOnly ? m.close_position() : m.open_position()}</td>
                <td>{order.average || order.price || '-'}</td>
                <td>{order.amount}</td>
                <td>{order.status}</td>
                <td>
                  <button class="btn btn-xs bg-primary/90 hover:bg-primary text-primary-content border-none" onclick={() => showOrder(i)}>
                    {m.view()}
                  </button>
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      {:else if tabName === 'position' && $acc.env !== 'dry_run' && privateData === 'ready'}
        <table class="table table-sm">
          <thead>
            <tr>
              <th class="bg-base-200/30 font-medium text-sm">{m.pair()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.time()}({$displayTimezone})</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.side()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.entry_price()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.amount()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.notional()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.leverage()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.unrealized_pnl()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.margin_mode()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.actions()}</th>
            </tr>
          </thead>
          <tbody>
            {#each exgposList as pos, i}
              <tr class="hover:bg-base-200/50 transition-colors">
                <td>{pos.symbol}</td>
                <td>{fmtDateStr(pos.timestamp, undefined, $displayTimezone)}</td>
                <td>{pos.side === 'long' ? m.long() : m.short()}</td>
                <td>{pos.entryPrice?.toFixed(4)}</td>
                <td>{pos.contracts?.toFixed(4)}</td>
                <td>{pos.notional?.toFixed(4)}</td>
                <td>{pos.leverage}x</td>
                <td class={pos.unrealizedPnl >= 0 ? 'text-success' : 'text-error'}>
                  {pos.unrealizedPnl?.toFixed(4)}
                </td>
                <td>{pos.marginMode}</td>
                <td>
                  <div class="flex gap-2">
                    <button class="btn btn-xs bg-primary/90 hover:bg-primary text-primary-content border-none" onclick={() => showOrder(i)}>
                      {m.view()}
                    </button>
                    {#if canWrite}
                      <button class="btn btn-xs bg-error/90 hover:bg-error text-error-content border-none" onclick={() => clickCloseExgPos(i)}>
                        {m.close_position()}
                      </button>
                    {/if}
                  </div>
                  {#if !showCloseExg && positionCloseReceipt?.symbol === pos.symbol && positionCloseReceipt?.side === pos.side}
                    <OperationReceiptView receipt={positionCloseReceipt?.result} action={m.close_position()} />
                  {/if}
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      {/if}
    </div>

    <!-- 修改分页控制 -->
    {#if tabName === 'bot'}
      {@render pagination(0, pageSize, currentPage, loadData, pSize => {pageSize = pSize }, !banodList.length)}
    {/if}
  </div>
</div>

<!-- Modals -->
<InOutOrderDetail bind:show={showOdDetail} order={selectedOrder} editable={(selectedOrder?.status ?? 0) < 4 }
  lifecycleExchange={detailExchange} {loadLifecycle}>
  {#snippet diagnostics(order)}
    <DiagnosticLinks current="order" selection={linkedOrderDiagnostics(order, linked)} />
  {/snippet}
</InOutOrderDetail>
{#if $acc.env !== 'dry_run'}
  <ExgOrderDetail bind:show={showExOdDetail} order={selectedExgOrder} />
  <ExgPositionDetail bind:show={showExgPosDetail} pos={selectedExgPos} />
{/if}

<Modal title={entryReview ? m.live_review_entry() : m.open_order()} bind:show={showOpenOrder} width={560} buttons={[]}>
  {#if entryReview && entryJob}
    <dl class="grid grid-cols-[auto_1fr] gap-x-4 gap-y-2 text-sm">
      <dt>{m.live_account()}</dt><dd class="break-all">{$acc.account}</dd>
      <dt>{m.strat_job()}</dt><dd class="break-all">{entryJob.pair} · {entryJob.tf} · {entryJob.strategy}</dd>
      <dt>{m.side()}</dt><dd>{entrySide === 'long' ? m.long() : m.short()}</dd>
      <dt>{m.enter_cost()}</dt><dd>{entryCost} {getQuoteCode(entryJob.pair)}</dd>
      <dt>{m.order_type()}</dt><dd>{entryType === 'limit' ? `${m.limit_order()} · ${entryLimit}` : m.market_order()}</dd>
      {#if entryStopLoss}
        <dt>{m.stop_loss_price()}</dt><dd>{entryStopLoss}</dd>
      {/if}
    </dl>
    <OperationReceiptView receipt={entryReceipt?.result} action={m.open_order()} success={m.live_entry_submitted()} />
    <div class="mt-4 flex justify-end gap-2">
      <button class="btn btn-sm btn-ghost" disabled={openingOd} onclick={() => entryReview = false}>{m.edit()}</button>
      <button class="btn btn-sm btn-primary" disabled={openingOd} onclick={doOpenOrder}>{m.confirm()}</button>
    </div>
  {:else}
    <form class="grid gap-3 sm:grid-cols-2" onsubmit={event => {
      event.preventDefault();
      if (entryJob && entryCost && (entryType !== 'limit' || entryLimit)) entryReview = true;
    }}>
      <label class="fieldset sm:col-span-2">
        <span class="label">{m.strat_job()}</span>
        <select class="select select-sm w-full" bind:value={selectedJob} required>
          {#each entryJobs as job (jobKey(job))}
            <option value={jobKey(job)}>{job.pair} · {job.tf} · {job.strategy}</option>
          {/each}
        </select>
      </label>
      <label class="fieldset">
        <span class="label">{m.side()}</span>
        <select class="select select-sm w-full" bind:value={entrySide}>
          <option value="long">{m.long()}</option>
          <option value="short">{m.short()}</option>
        </select>
      </label>
      <label class="fieldset">
        <span class="label">{m.enter_cost()} {entryJob ? getQuoteCode(entryJob.pair) : ''}</span>
        <input class="input input-sm w-full" type="number" min="0.00000001" step="any" bind:value={entryCost} required />
      </label>
      <label class="fieldset">
        <span class="label">{m.order_type()}</span>
        <select class="select select-sm w-full" bind:value={entryType}>
          <option value="market">{m.market_order()}</option>
          <option value="limit">{m.limit_order()}</option>
        </select>
      </label>
      {#if entryType === 'limit'}
        <label class="fieldset">
          <span class="label">{m.price()}</span>
          <input class="input input-sm w-full" type="number" min="0.00000001" step="any" bind:value={entryLimit} required />
        </label>
      {/if}
      <label class="fieldset">
        <span class="label">{m.stop_loss_price()}</span>
        <input class="input input-sm w-full" type="number" min="0.00000001" step="any" bind:value={entryStopLoss} />
      </label>
      <div class="flex justify-end sm:col-span-2">
        <button type="submit" class="btn btn-sm btn-primary" disabled={openingOd}>{m.live_review_entry()}</button>
      </div>
    </form>
  {/if}
</Modal>

{#if $acc.env !== 'dry_run' && !showCloseReview}
  <Modal title={m.close_position()} bind:show={showCloseExg} width={800} buttons={[]}>
    <div class="space-y-4 p-4">
      <fieldset class="fieldset">
        <label class="label" for="symbol">{m.pair()}</label>
        <input id="symbol" type="text" class="input input-sm focus:outline-none text-sm font-mono" bind:value={closeExgPos.symbol} disabled />
      </fieldset>

      <fieldset class="fieldset">
        <label class="label" for="amount">{m.close_amount()}</label>
        <input id="amount" type="number" class="input input-sm focus:outline-none text-sm font-mono" bind:value={closeExgPos.amount} step="0.00000001" />
      </fieldset>

      <fieldset class="fieldset">
        <label class="label" for="percent">{closeExgPos.percent}%</label>
        <input id="percent" type="range" min="0" max="100" class="range range-primary range-sm" bind:value={closeExgPos.percent}
          onchange={() => onPosAmountChg(closeExgPos.percent)} />
      </fieldset>

      <fieldset class="fieldset">
        <label class="label">{m.order_type()}</label>
        <div class="flex gap-4 flex-1">
          <label class="label cursor-pointer">
            <input type="radio" class="radio" bind:group={closeExgPos.orderType} value="market" />
            <span class="ml-2">{m.market_order()}</span>
          </label>
          <label class="label cursor-pointer">
            <input type="radio" class="radio" bind:group={closeExgPos.orderType} value="limit" />
            <span class="ml-2">{m.limit_order()}</span>
          </label>
        </div>
      </fieldset>

      {#if closeExgPos.orderType === 'limit'}
        <fieldset class="fieldset">
          <label class="label" for="limitPrice">{m.price()}</label>
          <input id="limitPrice" type="number" class="input input-sm focus:outline-none text-sm font-mono" bind:value={closeExgPos.price} step="0.00000001" />
        </fieldset>
      {/if}

      {#if positionCloseReceipt?.symbol === closeExgPos.symbol && positionCloseReceipt?.side === closeExgPos.side}
        <OperationReceiptView receipt={positionCloseReceipt?.result} action={m.close_position()} />
      {/if}
      <div class="flex justify-end mt-4">
        <button
          class="btn btn-sm bg-primary/90 hover:bg-primary text-primary-content border-none"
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
    <div class="space-y-3">
      <p class="text-sm">{m.live_account()} <strong>{closeReview.account.account}</strong></p>
      {#if target.source === 'position' && target.symbol !== 'all'}
        <p class="text-sm">{m.order_type()} <strong>{target.orderType === 'limit' ? `${m.limit_order()} · ${target.price}` : m.market_order()}</strong></p>
      {/if}
      {#if closeReview.error}
        <p class="text-error text-sm" role="alert">{closeReview.error}</p>
      {:else if !closeReview.items}
        <p class="text-sm" role="status">{m.loading()}</p>
      {:else if !closeReview.items.length}
        <p class="text-sm" role="status">{m.wp16_no_close_items()}</p>
      {:else}
        <div class="overflow-x-auto max-h-80">
          <table class="table table-sm">
            <thead><tr><th>{m.symbol()}</th><th>{m.side()}</th><th>{m.amount()}</th><th>{m.notional()}</th><th>{m.wp16_estimated_pnl()}</th></tr></thead>
            <tbody>
              {#each closeReview.items as row}
                <tr>
                  <th scope="row" class="font-mono whitespace-nowrap">
                    {row.symbol} {#if row.order_id}<span class="opacity-70">#{row.order_id}</span>{/if}
                  </th>
                  <td>{row.side === 'short' ? m.short() : m.long()}</td>
                  <td class="font-mono">{row.quantity ?? '–'}</td>
                  <td class="font-mono">{row.notional?.toLocaleString(undefined, { maximumSignificantDigits: 10 }) ?? '–'}</td>
                  <td class="font-mono">{row.pnl?.toLocaleString(undefined, { maximumSignificantDigits: 10 }) ?? '–'}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
        <p class="text-xs text-base-content/70">{m.wp16_close_preview_basis()}</p>
      {/if}
      <div class="flex justify-end gap-2">
        <button class="btn btn-sm btn-ghost" disabled={closeSubmitting} onclick={() => showCloseReview = false}>{m.cancel()}</button>
        <button class="btn btn-sm btn-error" disabled={closeSubmitting || !canWrite || !closeReview.items?.length} onclick={submitClose}>
          {closeSubmitting ? m.loading() : m.confirm()}
        </button>
      </div>
    </div>
  {/if}
</Modal>
