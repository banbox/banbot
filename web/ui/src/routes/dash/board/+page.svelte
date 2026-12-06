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
  import { fmtTime, getUTCStamp } from '$lib/dateutil';
  import { fmtAmount } from '$lib/common';
  import Icon from '$lib/Icon.svelte';
  import { EmptyState, Kpi, PageHeader, Panel } from '$lib/ui';
  import { approvalList } from '$lib/dash/approvals';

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
    : m.no_entry_until({date: fmtTime(data.allowTradeAt, $displayTimezone, true)}));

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
    normal: {label: m.live_normal, color: 'text-success', badge: 'badge-success'},
    stalled: {label: m.live_stalled, color: 'text-warning', badge: 'badge-warning'},
    error: {label: m.live_error, color: 'text-error', badge: 'badge-error'},
    unknown: {label: m.live_unknown, color: 'bb-subtle', badge: ''}
  };

  // 待审批数据由外壳定时刷新，这里只读取同一个 store，不额外发请求
  const approvals = $derived($approvalList?.data?.enabled ? $approvalList.data : undefined);
  const pendingItems = $derived(approvals?.items.filter(item => item.status === 'pending') ?? []);
  const approvalActions: Record<string, () => string> = {
    close_order: m.approvals_action_close, close_all_orders: m.approvals_action_close_all,
    force_enter: m.approvals_action_enter, set_job_params: m.approvals_action_params,
    enable_job: m.approvals_action_enable_job, disable_job: m.approvals_action_disable_job,
    pause_entries: m.approvals_action_pause, resume_entries: m.approvals_action_resume
  };

  const entryAllowed = $derived(data.allowTradeAt <= getUTCStamp());
  const envText = $derived(data.env === 'dry_run' ? m.env_dry_run() : data.env === 'prod' ? m.env_prod() : data.env);

  function signed(value: number, digits: number) {
    return (value > 0 ? '+' : '') + fmtAmount(value, digits, digits);
  }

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

<div class="bb-page">
  <PageHeader title={m.nav_overview()}>
    {#snippet meta()}
      <span class="badge badge-soft {entryAllowed ? 'badge-success' : 'badge-warning'}">{entryStatus}</span>
      {#if data.exchange}<span class="text-[0.8125rem] bb-muted">{data.exchange}.{data.market}</span>{/if}
    {/snippet}
  </PageHeader>

  <nav class="bb-health" aria-label={m.dashm_health()}>
    {#each checks as check (check.key)}
      {@const signal = execution?.health[check.key]}
      {@const state = states[signal?.state ?? 'unknown']}
      <a href={check.key === 'strategy' ? '#strategy-bars' : localizeHref('/dash/log?topic=' + check.key)}>
        <span class="text-xs bb-subtle">{check.label()}</span>
        <span class="flex items-baseline gap-2">
          <span class="flex items-center gap-1.5 text-sm font-semibold {state.color}">
            <span class="bb-dot" aria-hidden="true"></span>{state.label()}
          </span>
          <span class="ml-auto truncate text-xs bb-subtle">
            {fmtTime(signal?.updated_ms, $displayTimezone, true)}
          </span>
        </span>
      </a>
    {/each}
  </nav>

  <div class="bb-kpis">
    {#if execution?.equity != null}
      <Kpi label={m.exec_equity()} value={fmtAmount(execution.equity, 2, 2)}
        sub={execution.available != null ? `${m.exec_available()} ${fmtAmount(execution.available, 2, 2)} ${execution.currency ?? ''}` : execution.currency} />
    {:else}
      <Kpi label={m.wallet_total()} value={balanceState === 'ready' ? fmtAmount(data.balanceTotal, 2, 2) : '-'}
        sub={balanceState === 'loading' ? m.loading() : balanceState === 'unavailable' ? m.live_balance_unavailable() : undefined} />
    {/if}
    <Kpi label={m.dashm_kpi_total_pnl()} value={signed(data.allProfitSum, 2)} trend={data.allProfitSum}
      sub={`${m.total_profit_rate()} ${signed(data.allProfitPctSum, 1)}%`} />
    <Kpi label={m.dashm_kpi_closed_pnl()} value={signed(data.doneProfitSum, 2)} trend={data.doneProfitSum}
      sub={`${m.total_profit_rate()} ${signed(data.doneProfitPctSum, 1)}%`} />
    <Kpi label={m.open_close_num()} value={`${data.orderNum - data.doneOrderNum} / ${data.doneOrderNum}`}
      sub={`${m.watch_pairs()} ${data.pairs.length}`} />
    <Kpi label={m.win_loss_rate()} sub={`${m.profit_factor()} ${fmtAmount(data.profitFactor, 2, 2)}`}>
      <span class="up">{data.winNum}</span><span class="mx-1 bb-subtle font-normal">/</span><span class="down">{data.lossNum}</span><span class="mx-1 bb-subtle font-normal">/</span>{(data.winRate * 100).toFixed(0)}%
    </Kpi>
  </div>

  <div class="grid items-start gap-4 lg:grid-cols-[minmax(0,1fr)_20rem]">
    <div class="flex min-w-0 flex-col gap-4">
      <section id="strategy-bars" class="scroll-mt-16">
        <Panel title={m.live_strategy_progress()} count={execution?.strategy_jobs?.length || undefined} flush>
          {#if execution?.strategy_jobs?.length}
            <div class="bb-scroll-x max-h-[26rem] overflow-auto">
              <table class="table table-sm table-pin-rows">
                <thead>
                  <tr>
                    <th class="w-full">{m.result_strategy_id()}</th>
                    <th class="max-sm:hidden">{m.factor_instrument()}</th>
                    <th class="max-sm:hidden">{m.timeframe()}</th>
                    <th>{m.status()}</th>
                    <th>{m.live_last_bar()}</th>
                    <th class="max-sm:hidden">{m.live_expected_bar()}</th>
                  </tr>
                </thead>
                <tbody>
                  {#each execution.strategy_jobs as job (JSON.stringify([job.pair, job.tf, job.strategy]))}
                    {@const state = states[job.state] ?? states.unknown}
                    <tr>
                      <!-- 策略名占剩余宽度并截断；手机宽度下品种与周期并入第二行 -->
                      <td class="w-full max-w-0">
                        <span class="block min-w-[6.5rem] truncate" title={job.strategy}>{job.strategy}</span>
                        <span class="block truncate text-xs bb-muted sm:hidden">{job.pair} · {job.tf}</span>
                      </td>
                      <td class="whitespace-nowrap font-medium max-sm:hidden">{job.pair}</td>
                      <td class="bb-muted max-sm:hidden">{job.tf}</td>
                      <td><span class="badge badge-soft badge-sm whitespace-nowrap {state.badge}">{state.label()}</span></td>
                      <td class="whitespace-nowrap" title={fmtTime(job.last_bar_ms, $displayTimezone)}>
                        <span class="sm:hidden">{fmtTime(job.last_bar_ms, $displayTimezone, true)}</span>
                        <span class="max-sm:hidden">{fmtTime(job.last_bar_ms, $displayTimezone)}</span>
                      </td>
                      <td class="whitespace-nowrap max-sm:hidden">{fmtTime(job.expected_bar_ms, $displayTimezone)}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            </div>
          {:else}
            <EmptyState title={execution ? m.no_data() : m.live_unknown()} description={m.dashm_progress_empty()}>
              <a class="btn btn-sm" href={localizeHref('/dash/strat_job')}>{m.strat_job()}</a>
            </EmptyState>
          {/if}
        </Panel>
      </section>

      <Panel title={m.wallet_balance()} flush>
        {#snippet actions()}
          {#if data.balanceItems.length > 1}
            <span class="num text-[0.8125rem] bb-muted">{m.total()} <span class="font-semibold text-base-content">{fmtAmount(data.balanceTotal)}</span></span>
          {/if}
          {#if data.env !== 'dry_run'}
            <button type="button" class="btn btn-ghost btn-xs" onclick={refreshWallet}>
              <Icon name="refresh" class="size-3.5" />{m.refresh()}
            </button>
          {/if}
        {/snippet}
        {#if walletReceipt}
          <div class="border-b border-base-300 px-4 py-2">
            <OperationReceiptView receipt={walletReceipt} action={m.refresh()} success={m.u6_receipt_wallet_refreshed()} />
          </div>
        {/if}
        {#if balanceState === 'loading'}
          <div class="flex flex-col gap-2 px-4 py-3" role="status" aria-label={m.loading()}>
            <span class="skeleton h-4 w-2/3"></span><span class="skeleton h-4 w-1/2"></span>
          </div>
        {:else if balanceState === 'unavailable'}
          <EmptyState tone="error" title={m.live_balance_unavailable()} description={m.dash_status_unavailable_hint()} />
        {:else if !data.balanceItems.length}
          <EmptyState title={m.no_data()} />
        {/if}
        {#if data.balanceItems.length}
          <table class="table table-sm">
            <thead>
              <tr>
                <th>{m.asset()}</th>
                <th class="num">{m.wallet_total()}</th>
                <th class="num">{m.wallet_free()}</th>
                <th class="num">{m.wallet_upol()}</th>
              </tr>
            </thead>
            <tbody>
              {#each data.balanceItems as item}
                <tr>
                  <td class="font-medium">{item.symbol}</td>
                  <td class="num">{fmtAmount(item.total)}</td>
                  <td class="num">{fmtAmount(item.free)}</td>
                  <td class="num" class:up={item.upol > 0} class:down={item.upol < 0}>{fmtAmount(item.upol)}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </Panel>

      <Panel title={m.trading_stats()} flush>
        <table class="table table-sm">
          <thead>
            <tr>
              <th>{m.dashm_stats_scope()}</th>
              <th class="num">{m.avg_profit_rate()}</th>
              <th class="num">{m.avg_profit()}</th>
              <th class="num">{m.total_profit_rate()}</th>
              <th class="num">{m.total_profit()}</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td class="font-medium">{m.all_orders()}</td>
              <td class="num" class:up={data.allProfitPctMean > 0} class:down={data.allProfitPctMean < 0}>{data.allProfitPctMean.toFixed(1)}%</td>
              <td class="num" class:up={data.allProfitMean > 0} class:down={data.allProfitMean < 0}>{fmtAmount(data.allProfitMean, 4, 2)}</td>
              <td class="num" class:up={data.allProfitPctSum > 0} class:down={data.allProfitPctSum < 0}>{data.allProfitPctSum.toFixed(1)}%</td>
              <td class="num" class:up={data.allProfitSum > 0} class:down={data.allProfitSum < 0}>{fmtAmount(data.allProfitSum, 4, 2)}</td>
            </tr>
            <tr>
              <td class="font-medium">{m.closed_orders()}</td>
              <td class="num" class:up={data.doneProfitPctMean > 0} class:down={data.doneProfitPctMean < 0}>{data.doneProfitPctMean.toFixed(1)}%</td>
              <td class="num" class:up={data.doneProfitMean > 0} class:down={data.doneProfitMean < 0}>{fmtAmount(data.doneProfitMean, 4, 2)}</td>
              <td class="num" class:up={data.doneProfitPctSum > 0} class:down={data.doneProfitPctSum < 0}>{data.doneProfitPctSum.toFixed(1)}%</td>
              <td class="num" class:up={data.doneProfitSum > 0} class:down={data.doneProfitSum < 0}>{fmtAmount(data.doneProfitSum, 4, 2)}</td>
            </tr>
          </tbody>
        </table>
      </Panel>
    </div>

    <aside class="flex min-w-0 flex-col gap-4">
      {#if approvals}
        <Panel title={m.approvals_pending()} count={approvals.pending_count} flush>
          {#snippet actions()}
            <a class="btn btn-ghost btn-xs" href={localizeHref('/dash/approvals')}>
              {m.approvals_title()}<Icon name="arrow-right" class="size-3.5" />
            </a>
          {/snippet}
          {#if pendingItems.length}
            <ul>
              {#each pendingItems.slice(0, 5) as item (item.id)}
                <li class="border-b border-base-300 last:border-b-0">
                  <a class="bb-pending" href={localizeHref('/dash/approvals?id=' + encodeURIComponent(item.id))}>
                    <span class="min-w-0">
                      <span class="block text-[0.8125rem] font-medium wrap-anywhere">{approvalActions[item.action]?.() ?? item.action}</span>
                      <span class="block text-xs bb-subtle wrap-anywhere">
                        {item.applicant} · <span class="whitespace-nowrap">{fmtTime(item.created_at_ms, $displayTimezone, true)}</span>
                      </span>
                    </span>
                    <span class="btn btn-primary btn-xs ml-auto shrink-0">{m.approvals_review()}</span>
                  </a>
                </li>
              {/each}
            </ul>
          {:else}
            <p class="px-4 py-3 text-[0.8125rem] bb-muted">{m.dashm_pending_none()}</p>
          {/if}
        </Panel>
      {/if}

      {#if $acc.account && $acc.token}
        {#key JSON.stringify([$acc.url, $acc.account, $acc.token])}
          <Lifecycle />
        {/key}
      {/if}

      <Panel title={m.dashm_entry_control()}>
        <dl class="bb-dl">
          <dt>{m.entry_status()}</dt>
          <dd class={entryAllowed ? '' : 'font-medium text-warning'}>{entryStatus}</dd>
        </dl>
        <form class="mt-3 flex items-end gap-2" novalidate onsubmit={event => { event.preventDefault(); saveAllowEntry(); }}>
          <label class="flex min-w-0 flex-1 flex-col gap-1 text-sm">
            <span class="bb-muted">{m.delay_hours()}</span>
            <input type="number" class="input input-sm w-full" bind:value={delayHours} min="0" max="9999" step="0.1" />
          </label>
          <button type="submit" class="btn btn-sm">{m.save()}</button>
        </form>
        {#if timingReceipt}
          <div class="mt-2">
            <OperationReceiptView receipt={timingReceipt} action={m.delay_hours()} success={m.u6_receipt_entry_updated()} />
          </div>
        {/if}
      </Panel>

      <Panel title={m.system_info()}>
        <dl class="bb-dl">
          <dt>{m.run_env()}</dt><dd>{envText || '-'}</dd>
          <dt>{m.market()}</dt><dd>{data.exchange ? `${data.exchange}.${data.market}` : '-'}</dd>
          <dt>{m.timeframes()}</dt><dd>{data.runTfs.join(', ') || '-'}</dd>
          <dt>{m.watch_pairs()}</dt><dd>{data.pairs.length}</dd>
          <dt>CPU</dt><dd>{data.cpuPct.toFixed(1)}%</dd>
          <dt>RAM</dt><dd>{data.ramPct.toFixed(1)}%</dd>
          <dt>{m.last_active()}</dt><dd>{fmtTime(data.lastProcess, $displayTimezone)}</dd>
          <dt>{m.start_time()}</dt><dd>{fmtTime(data.botStartMs, $displayTimezone)}</dd>
        </dl>
      </Panel>

    </aside>
  </div>
</div>

<style>
  .bb-health {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(11.5rem, 1fr));
    border: 1px solid var(--color-base-300);
    border-radius: var(--radius-box);
    background: var(--color-base-100);
    overflow: hidden;
  }
  .bb-health > a {
    display: flex;
    flex-direction: column;
    gap: 0.125rem;
    min-width: 0;
    padding: 0.5rem 0.875rem;
    /* 相邻单元之间各画一条 1px 线，换行后不会留下色块 */
    box-shadow: 1px 0 0 var(--color-base-300), 0 1px 0 var(--color-base-300);
    transition: background-color 150ms var(--bb-ease);
  }
  .bb-health > a:hover { background: var(--bb-hover); }
  .bb-dot { width: 0.4375rem; height: 0.4375rem; border-radius: 9999px; background: currentColor; }

  .bb-pending {
    display: flex;
    align-items: center;
    gap: 0.75rem;
    padding: 0.5rem 1rem;
    transition: background-color 150ms var(--bb-ease);
  }
  .bb-pending:hover { background: var(--bb-hover); }
</style>
