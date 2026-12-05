<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { onMount } from 'svelte';
  import * as m from '$lib/paraglide/messages.js';
  import { getAccApi, postAccApi } from '$lib/netio';
  import { acc } from '$lib/dash/store';
  import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
  import { createReceiptSession, operationReceipt, type OperationReceipt } from '$lib/dash/operation-receipt';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { getExecutionStatus, watchDashboard, type ExecutionStatus } from '$lib/dash/events';
  import Lifecycle from '../../../lib/dash/Lifecycle.svelte';
  import { fmtDateStr, fmtDateStrTZ, getUTCStamp } from '$lib/dateutil';
  import Icon from '$lib/Icon.svelte';

  interface BalanceItem{
    symbol: string;
    total: number;
    upol: number;
    free: number;
    used: number;
    total_fiat: number;
  }

  interface BotStatus {
    cpuPct: number;
    ramPct: number;
    lastProcess: number;
    allowTradeAt: number;
    doneProfitPctMean: number;
    doneProfitMean: number;
    doneProfitPctSum: number;
    doneProfitSum: number;
    allProfitPctMean: number;
    allProfitMean: number;
    allProfitPctSum: number;
    allProfitSum: number;
    orderNum: number;
    doneOrderNum: number;
    firstOdTs: number;
    lastOdTs: number;
    avgDuration: number;
    bestPair: string;
    bestProfitPct: number;
    winNum: number;
    lossNum: number;
    profitFactor: number;
    winRate: number;
    expectancy: number;
    expectancyRatio: number;
    maxDrawdownPct: number;
    maxDrawdownVal: number;
    totalCost: number;
    botStartMs: number;
    balanceTotal: number;
    balanceItems: BalanceItem[];
    runTfs: string[];
    exchange: string;
    market: string;
    pairs: string[];
    env: string;
  }

  let data = $state<BotStatus>({
    cpuPct: 0,
    ramPct: 0,
    lastProcess: 0,
    allowTradeAt: 0,
    doneProfitPctMean: 0,
    doneProfitMean: 0,
    doneProfitPctSum: 0,
    doneProfitSum: 0,
    allProfitPctMean: 0,
    allProfitMean: 0,
    allProfitPctSum: 0,
    allProfitSum: 0,
    orderNum: 0,
    doneOrderNum: 0,
    firstOdTs: 0,
    lastOdTs: 0,
    avgDuration: 0,
    bestPair: '',
    bestProfitPct: 0,
    winNum: 0,
    lossNum: 0,
    profitFactor: 0,
    winRate: 0,
    expectancy: 0,
    expectancyRatio: 0,
    maxDrawdownPct: 0,
    maxDrawdownVal: 0,
    totalCost: 0,
    botStartMs: 0,
    balanceTotal: 0,
    balanceItems: [],
    runTfs: [],
    exchange: '',
    market: '',
    pairs: [],
    env: ''
  });

  let delayHours = $state(3);
  const receiptSession = createReceiptSession();
  let timingReceipt = $state<OperationReceipt>();
  let walletReceipt = $state<OperationReceipt>();
  let balanceState = $state<'loading' | 'ready' | 'unavailable'>('loading');
  let entryStatus = $derived(data.allowTradeAt <= getUTCStamp()
    ? m.allow_entry()
    : m.no_entry_until({date: fmtDateStr(data.allowTradeAt, 'MM-DD HH:mm', $displayTimezone)}));

  async function saveAllowEntry() {
    const secs = delayHours * 3600;
    const isCurrent = receiptSession.capture();
    const rsp = await postAccApi('/delay_entry', {secs});
    if (!isCurrent()) return;
    timingReceipt = operationReceipt(rsp.code === 200 && !rsp.allowTradeAt ? { code: 400 } : rsp);
    if(rsp.code === 200 && rsp.allowTradeAt) {
      data.allowTradeAt = rsp.allowTradeAt;
    }
  }

  async function refreshWallet(){
    const isCurrent = receiptSession.capture();
    const rsp = await postAccApi('/refresh_wallet', {});
    if (!isCurrent()) return;
    walletReceipt = operationReceipt(rsp);
    if(rsp.code === 200) {
      data.balanceTotal = rsp.total ?? 0;
      data.balanceItems = rsp.items ?? [];
      balanceState = 'ready';
    }
  }

  onMount(() => {
    const unsubscribe = acc.subscribe(account => {
      if (receiptSession.select(account)) timingReceipt = walletReceipt = undefined;
    });
    return () => { receiptSession.select(); unsubscribe(); };
  });

  let execution = $state<ExecutionStatus | null>(null);
  const checks = [
    {key: 'process', label: m.live_process},
    {key: 'market', label: m.live_market_freshness},
    {key: 'connection', label: m.live_execution_connection},
    {key: 'reconciliation', label: m.live_reconciliation},
    {key: 'strategy', label: m.live_strategy_progress}
  ] as const;
  const states = {
    normal: {label: m.live_normal, color: 'text-success'},
    stalled: {label: m.live_stalled, color: 'text-warning'},
    error: {label: m.live_error, color: 'text-error'},
    unknown: {label: m.live_unknown, color: 'text-base-content/60'}
  };

  onMount(() => watchDashboard(['execution', 'orders', 'balance'], async (changed, isCurrent) => {
    if (!isCurrent()) return;
    const requests: Promise<void>[] = [];
    if (changed.has('execution')) {
      requests.push(getExecutionStatus().then(status => {
        if (isCurrent()) execution = status;
      }));
    }
    if (changed.has('orders') || changed.has('balance')) {
      requests.push(getAccApi('/statistics').then(response => {
        if (isCurrent() && response.code === 200) Object.assign(data, response);
      }));
    }
    if (changed.has('balance')) {
      requests.push(
        getAccApi('/bot_info').then(response => {
          if (isCurrent() && response.code === 200) Object.assign(data, response);
        }),
        getAccApi('/balance').then(response => {
          if (!isCurrent()) return;
          balanceState = response.code === 200 ? 'ready' : 'unavailable';
          if (response.code === 200) {
            data.balanceTotal = response.total ?? 0;
            data.balanceItems = response.items ?? [];
          }
        })
      );
    }
    await Promise.all(requests);
  }, ['orders']));
</script>

<div class="space-y-6 p-4">
  <div class="grid grid-cols-2 gap-px overflow-hidden rounded-lg border border-base-200 bg-base-200 lg:grid-cols-5">
    {#each checks as check (check.key)}
      {@const signal = execution?.health[check.key]}
      {@const state = states[signal?.state ?? 'unknown']}
      <a class="min-w-0 bg-base-100 px-4 py-3 hover:bg-base-200/70" href={check.key === 'strategy' ? '#strategy-bars' : localizeHref('/dash/log?topic=' + check.key)}>
        <div class="text-sm">{check.label()}</div>
        <div class="mt-1 font-medium {state.color}">{state.label()}</div>
        <div class="mt-1 text-xs text-base-content/60">
          {signal?.updated_ms ? fmtDateStrTZ(signal.updated_ms, 'YYYY-MM-DD HH:mm:ssZZ', $displayTimezone) : '—'}
        </div>
      </a>
    {/each}
  </div>
  <section id="strategy-bars" class="space-y-2">
    <h2 class="text-base font-semibold">{m.live_strategy_progress()}</h2>
    {#if execution?.strategy_jobs?.length}
      <div class="max-h-72 overflow-auto">
        <table class="table table-sm table-pin-rows">
          <thead><tr><th>{m.result_strategy_id()}</th><th>{m.factor_instrument()}</th><th>{m.status()}</th><th>{m.live_last_bar()}</th><th>{m.live_expected_bar()}</th></tr></thead>
          <tbody>
            {#each execution.strategy_jobs as job (JSON.stringify([job.pair, job.tf, job.strategy]))}
              {@const state = states[job.state]}
              <tr>
                <td>{job.strategy}</td><td>{job.pair} · {job.tf}</td><td class={state.color}>{state.label()}</td>
                <td class="whitespace-nowrap">{job.last_bar_ms ? fmtDateStr(job.last_bar_ms, undefined, $displayTimezone) : '—'}</td>
                <td class="whitespace-nowrap">{job.expected_bar_ms ? fmtDateStr(job.expected_bar_ms, undefined, $displayTimezone) : '—'}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    {:else}
      <p class="text-sm text-base-content/65">{m.live_unknown()}</p>
    {/if}
  </section>
  <!-- Stats Row -->
  <div class="stats shadow-md bg-base-100 rounded-lg w-full border border-base-200">
    <div class="stat px-4">
      <div class="stat-title text-sm text-base-content/70">{m.watch_pairs()}</div>
      <div class="stat-value text-2xl mt-1.5">{data.pairs.length}</div>
    </div>
    
    <div class="stat px-4">
      <div class="stat-title text-sm text-base-content/70">{m.open_close_num()}</div>
      <div class="stat-value text-2xl mt-1.5">{data.orderNum - data.doneOrderNum} / {data.doneOrderNum}</div>
    </div>
    
    <div class="stat px-4">
      <div class="stat-title text-sm text-base-content/70">{m.win_loss_rate()}</div>
      <div class="stat-value text-2xl mt-1.5">
        <span class="text-success">{data.winNum}</span> / <span class="text-error">{data.lossNum}</span> / <span class="text-primary">{(data.winRate * 100).toFixed(0)}%</span>
      </div>
    </div>
    
    <div class="stat px-4">
      <div class="stat-title text-sm text-base-content/70">{m.profit_factor()}</div>
      <div class="stat-value text-2xl mt-1.5">{data.profitFactor.toFixed(2)}</div>
    </div>
  </div>

  <!-- System Info -->
  <div class="card bg-base-100 shadow-md hover:shadow-lg transition-shadow rounded-lg border border-base-200">
    <div class="card-body p-4">
      <h2 class="card-title text-lg font-medium mb-3">{m.system_info()}</h2>
      <div class="grid grid-cols-1 md:grid-cols-3 gap-4">
        <div class="flex items-center space-x-2">
          <span class="text-sm text-base-content/70">CPU:</span>
          <span class="text-sm">{data.cpuPct.toFixed(1)}%</span>
        </div>
        <div class="flex items-center space-x-2">
          <span class="text-sm text-base-content/70">{m.market()}:</span>
          <span class="text-sm font-mono">{data.exchange}.{data.market}</span>
        </div>
        <div class="flex items-center space-x-2">
          <span class="text-sm text-base-content/70">{m.last_active()}:</span>
          <span class="text-sm">{fmtDateStrTZ(data.lastProcess, undefined, $displayTimezone)}</span>
        </div>
        <div class="flex items-center space-x-2">
          <span class="text-sm text-base-content/70">RAM:</span>
          <span class="text-sm">{data.ramPct.toFixed(1)}%</span>
        </div>
        <div class="flex items-center space-x-2">
          <span class="text-sm text-base-content/70">{m.timeframes()}:</span>
          <span class="text-sm font-mono">{data.runTfs.join(', ')}</span>
        </div>
        <div class="flex items-center space-x-2">
          <span class="text-sm text-base-content/70">{m.start_time()}:</span>
          <span class="text-sm">{fmtDateStrTZ(data.botStartMs, undefined, $displayTimezone)}</span>
        </div>
      </div>
    </div>
  </div>

  {#if $acc.account && $acc.token}
    {#key JSON.stringify([$acc.url, $acc.account, $acc.token])}
      <Lifecycle />
    {/key}
  {/if}

  <!-- Trading Stats -->
  <div class="card bg-base-100 shadow-md hover:shadow-lg transition-shadow rounded-lg border border-base-200">
    <div class="card-body p-4">
      <h2 class="card-title text-lg font-medium mb-3">{m.trading_stats()}</h2>
      <div class="mb-4 flex flex-wrap items-center gap-3">
        <span class="text-sm text-base-content/70">{m.run_env()}:</span>
        <span class="text-sm mr-8">{data.env}</span>
        <span class="text-sm text-base-content/70">{m.entry_status()}:</span>
        <span class="text-sm mr-4">{entryStatus}</span>
        <div class="join shadow-sm">
          <span class="join-item px-3 py-2 flex items-center bg-base-200/50 text-sm text-base-content/70">
            {m.delay_hours()}
          </span>
          <input type="number" class="input join-item w-20 focus:outline-none text-sm"
                 bind:value={delayHours}
                 min="0" max="9999" step="0.1"/>
          <button class="btn join-item hover:bg-primary hover:text-primary-content transition-colors" onclick={saveAllowEntry}>
            {m.save()}
          </button>
        </div>
      </div>
      <OperationReceiptView receipt={timingReceipt} action={m.delay_hours()} success={m.u6_receipt_entry_updated()} />
      <div class="overflow-x-auto">
        <table class="table table-sm">
          <tbody>
            <!-- All Orders -->
            <tr>
              <th colspan="4" class="text-center bg-base-200/50 font-medium text-sm">{m.all_orders()}</th>
            </tr>
            <tr>
              <td class="text-sm text-base-content/70">{m.avg_profit_rate()}</td>
              <td class="text-sm font-mono">{data.allProfitPctMean.toFixed(1)}%</td>
              <td class="text-sm text-base-content/70">{m.avg_profit()}</td>
              <td class="text-sm font-mono">{data.allProfitMean.toFixed(5)}</td>
            </tr>
            <tr>
              <td class="text-sm text-base-content/70">{m.total_profit_rate()}</td>
              <td class="text-sm font-mono">{data.allProfitPctSum.toFixed(1)}%</td>
              <td class="text-sm text-base-content/70">{m.total_profit()}</td>
              <td class="text-sm font-mono">{data.allProfitSum.toFixed(5)}</td>
            </tr>
            
            <!-- Closed Orders -->
            <tr>
              <th colspan="4" class="text-center bg-base-200/50 font-medium text-sm">{m.closed_orders()}</th>
            </tr>
            <tr>
              <td class="text-sm text-base-content/70">{m.avg_profit_rate()}</td>
              <td class="text-sm font-mono">{data.doneProfitPctMean.toFixed(1)}%</td>
              <td class="text-sm text-base-content/70">{m.avg_profit()}</td>
              <td class="text-sm font-mono">{data.doneProfitMean.toFixed(5)}</td>
            </tr>
            <tr>
              <td class="text-sm text-base-content/70">{m.total_profit_rate()}</td>
              <td class="text-sm font-mono">{data.doneProfitPctSum.toFixed(1)}%</td>
              <td class="text-sm text-base-content/70">{m.total_profit()}</td>
              <td class="text-sm font-mono">{data.doneProfitSum.toFixed(5)}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- Balance Info -->
  <div class="card bg-base-100 shadow-md hover:shadow-lg transition-shadow rounded-lg border border-base-200">
    <div class="card-body p-4">
      <h2 class="card-title text-lg font-medium mb-3">
        {m.wallet_balance()}
        {#if data.env !== 'dry_run'}
          <Icon name="refresh" class="size-6 cursor-pointer" onclick={refreshWallet}/>
        {/if}
      </h2>
      <OperationReceiptView receipt={walletReceipt} action={m.refresh()} success={m.u6_receipt_wallet_refreshed()} />
      {#if balanceState !== 'ready' || !data.balanceItems.length}
        <p class="text-sm text-base-content/75" role="status">
          {balanceState === 'loading' ? m.loading() : balanceState === 'unavailable' ? m.live_balance_unavailable() : m.no_data()}
        </p>
      {/if}
      {#if data.balanceItems.length > 1}
        <div class="text-base font-medium mb-3 text-primary">{m.total()}: {data.balanceTotal.toFixed(4)}</div>
      {/if}
      <div class="flex flex-wrap gap-2">
        {#each data.balanceItems as item}
          <div class="badge badge-md gap-1.5 py-2.5 px-3 bg-base-200/70 text-base-content border-none">
            <span class="font-medium text-sm">{item.symbol}</span>
            <span class="text-primary text-sm font-mono" title={m.wallet_total()}>{item.total.toFixed(6)}</span>
            <span class="text-info text-sm font-mono" title={m.wallet_free()}>/ {item.free.toFixed(6)}</span>
            <span class="text-info text-sm font-mono" title={m.wallet_upol()}>/ {item.upol.toFixed(6)}</span>
          </div>
        {/each}
      </div>
    </div>
  </div>
</div>
