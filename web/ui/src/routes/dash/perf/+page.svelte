<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { tick, untrack } from 'svelte';
  import { acc } from '$lib/dash/store';
  import { site } from '$lib/stores/site';
  import * as m from '$lib/paraglide/messages';
  import { getAccApi } from '$lib/netio';
  import { alerts } from '$lib/stores/alerts';
  import { fmtDuration, parseInputTime } from '$lib/dateutil';
  import { fmtAmount } from '$lib/common';
  import type {OdGroup} from '$lib/order/types';
  import {localizeHref} from "$lib/paraglide/runtime";
  import Icon from '$lib/Icon.svelte';
  import { EmptyState, Kpi, PageHeader, Panel } from '$lib/ui';

  let tabName = $state('day');
  let dataList = $state<OdGroup[]>([]);
  let exitTags = $state<OdGroup[]>([]);
  let enterTags = $state<OdGroup[]>([]);
  let allPairs = $state<string[]>([]);
  let selectedPairs = $state<string[]>([]);
  
  let durations = $state({
    wins: 0,
    draws: 0,
    losses: 0
  });

  let search = $state({
    startTime: '',
    stopTime: ''
  });

  const tabLabels = [
    { name: 'day', title: m.by_day() },
    { name: 'week', title: m.by_week() },
    { name: 'month', title: m.by_month() },
    { name: 'symbol', title: m.by_pair() }
  ];

  function timeFilters(timezone: string) {
    const start = parseInputTime(search.startTime, timezone);
    const stop = parseInputTime(search.stopTime, timezone);
    if (Number.isNaN(start) || Number.isNaN(stop)) {
      alerts.error(m.invalid_input_time());
      return;
    }
    return { start, stop };
  }

  let performanceRequest = 0;
  // 仅用于呈现：区分首次加载、刷新中与空结果
  let loading = $state(false);
  let loaded = $state(false);

  // 当前列表各分组的合计（接口最多返回 30 个分组）
  const totals = $derived.by(() => {
    let profit = 0, wins = 0, closed = 0;
    for (const row of dataList) {
      profit += row.profitSum ?? 0;
      wins += row.winNum ?? 0;
      closed += row.closeNum ?? 0;
    }
    return { profit, wins, closed };
  });
  // 柱状图：时间分组按时间先后排列，品种分组沿用接口顺序
  const bars = $derived.by(() => {
    const rows = tabName === 'symbol' ? [...dataList] : [...dataList].sort((a, b) => String(a.key).localeCompare(String(b.key)));
    const peak = Math.max(0, ...rows.map(row => Math.abs(row.profitSum ?? 0)));
    return { rows, peak };
  });

  function trend(value: number | undefined) {
    return !value ? '' : value > 0 ? 'up' : 'down';
  }

  function loadData() {
    return loadPerformance($displayTimezone);
  }

  async function loadPerformance(timezone: string) {
    const request = ++performanceRequest;
    const times = timeFilters(timezone);
    if (!times) return;
    const data = {
      groupBy: tabName,
      pairs: selectedPairs,
      ...times,
      timezone,
      limit: 30
    };

    loading = true;
    const rsp = await getAccApi('/performance', data);
    if (request !== performanceRequest) return;
    loading = false;
    loaded = true;
    dataList.splice(0, dataList.length, ...(rsp.items ?? []));
    exitTags.splice(0, exitTags.length, ...(rsp.exits ?? []));
    durations = rsp.durations ?? { wins: 0, draws: 0, losses: 0 };
    enterTags.splice(0, enterTags.length, ...(rsp.enters ?? []));
  }

  async function loadPairs() {
    const times = timeFilters($displayTimezone);
    if (!times) return;
    const rsp = await getAccApi('/task_pairs', times);
    allPairs = rsp.pairs ?? [];
    if (selectedPairs.length === 0) {
      selectedPairs = [...allPairs];
    }
  }

  function clickTab(name: string) {
    tabName = name;
    loadData();
  }

  let previousTimezone: string | undefined;
  $effect(() => {
    if (!$site.apiReady || !$acc.account) return;
    const timezone = $displayTimezone;
    if (timezone === previousTimezone) return;
    const firstLoad = previousTimezone === undefined;
    previousTimezone = timezone;
    untrack(() => {
      if (firstLoad || tabName !== 'symbol') void loadPerformance(timezone);
      if (firstLoad) void loadPairs();
    });
  });

</script>

{#snippet PerfTable(title: string, keyLabel: string, data: any[], pairLinks: boolean)}
<Panel {title} count={data.length || undefined} flush>
  {#if data.length}
    <table class="table table-sm">
      <thead>
        <tr>
          <th>{keyLabel}</th>
          <th class="num">{m.win_total_num()}</th>
          <th class="num">{m.win_rate()}</th>
          <th class="num">{m.total_profit()}</th>
          <th class="num">{m.profit_rate()}</th>
          {#if pairLinks}<th class="w-0"><span class="sr-only">{m.actions()}</span></th>{/if}
        </tr>
      </thead>
      <tbody>
        {#each data as row}
          <tr>
            <td class="font-medium wrap-anywhere">{row.key}</td>
            <td class="num">{row.winNum}/{row.closeNum}</td>
            <td class="num">{row.closeNum ? (row.winNum / row.closeNum * 100).toFixed(0) + '%' : '-'}</td>
            <td class="num {trend(row.profitSum)}">{fmtAmount(row.profitSum, 4, 2)}</td>
            <td class="num {trend(row.profitPct)}">{(row.profitPct * 100).toFixed(1)}%</td>
            {#if pairLinks}
              <td class="text-right">
                <a href={localizeHref("/dash/kline?pair="+row.key)} class="btn btn-ghost btn-xs">
                  <Icon name="candles" class="size-3.5" />{m.kline()}
                </a>
              </td>
            {/if}
          </tr>
        {/each}
      </tbody>
    </table>
  {:else if loading && !loaded}
    <div class="flex flex-col gap-2.5 px-4 py-4" role="status" aria-label={m.loading()}>
      <span class="skeleton h-4 w-full"></span><span class="skeleton h-4 w-3/4"></span>
    </div>
  {:else}
    <EmptyState title={m.dashm_perf_empty_title()} description={m.dashm_perf_empty_desc()} />
  {/if}
</Panel>
{/snippet}

<div class="bb-page">
  <PageHeader title={m.perf()}>
    <div class="tabs tabs-border" role="tablist">
      {#each tabLabels as {name, title}}
        <button type="button" role="tab" class="tab" class:tab-active={tabName === name} aria-selected={tabName === name}
          onclick={() => clickTab(name)}>
          {title}
        </button>
      {/each}
    </div>
  </PageHeader>

  <div class="bb-toolbar">
    <label class="input input-sm w-60 max-w-full">
      <span class="bb-subtle whitespace-nowrap">{m.start_time()}</span>
      <input type="text" class="grow" placeholder="20231012" bind:value={search.startTime} onchange={loadData} />
    </label>
    <label class="input input-sm w-60 max-w-full">
      <span class="bb-subtle whitespace-nowrap">{m.end_time()}</span>
      <input type="text" class="grow" placeholder="20231012" bind:value={search.stopTime} onchange={loadData} />
    </label>
    <span class="text-xs bb-subtle">{$displayTimezone}</span>
    {#if tabName !== 'symbol' && allPairs.length > 0}
      <details class="dropdown">
        <summary class="btn btn-sm">
          <Icon name="filter" class="size-4" />{m.dashm_perf_pairs({ num: selectedPairs.length, total: allPairs.length })}
          <Icon name="chevron-down" class="size-3.5" />
        </summary>
        <div class="dropdown-content z-30 mt-1 w-64 max-w-[90vw] rounded-md bg-base-100 p-2">
          <div class="mb-1 flex gap-1 border-b border-base-300 pb-1">
            <button type="button" class="btn btn-ghost btn-xs" onclick={() => { selectedPairs = [...allPairs]; loadData(); }}>{m.dashm_select_all()}</button>
            <button type="button" class="btn btn-ghost btn-xs" onclick={() => { selectedPairs = []; loadData(); }}>{m.dashm_select_none()}</button>
          </div>
          <div class="flex max-h-72 flex-col overflow-y-auto">
            {#each allPairs as pair}
              <label class="bb-check">
                <input
                  type="checkbox"
                  class="checkbox checkbox-primary checkbox-xs"
                  bind:group={selectedPairs}
                  value={pair}
                  onchange={() => tick().then(loadData)}
                />
                <span class="wrap-anywhere">{pair}</span>
              </label>
            {/each}
          </div>
        </div>
      </details>
    {/if}
    <button type="button" class="btn btn-ghost btn-sm ml-auto" disabled={loading} onclick={loadData}>
      {#if loading}
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
      {:else}
        <Icon name="refresh" class="size-4" />
      {/if}
      {m.refresh()}
    </button>
  </div>

  <div class="bb-kpis">
    <Kpi label={m.total_profit()} value={fmtAmount(totals.profit, 2, 2)} trend={totals.profit}
      sub={m.dashm_perf_groups({ num: dataList.length })} />
    <Kpi label={m.win_total_num()} value={`${totals.wins}/${totals.closed}`}
      sub={totals.closed ? `${m.win_rate()} ${(totals.wins / totals.closed * 100).toFixed(1)}%` : undefined} />
    <Kpi compact label={m.win_duration()} value={fmtDuration(durations.wins)} />
    <Kpi compact label={m.draw_duration()} value={fmtDuration(durations.draws)} />
    <Kpi compact label={m.loss_duration()} value={fmtDuration(durations.losses)} />
  </div>

  {#if bars.rows.length > 1 && bars.peak > 0}
    <Panel title={m.dashm_perf_chart()}>
      {#snippet actions()}
        <span class="num text-xs bb-subtle">±{fmtAmount(bars.peak, 2, 2)}</span>
      {/snippet}
      <div class="bb-bars" role="img" aria-label={m.dashm_perf_chart()}>
        {#each bars.rows as row}
          {@const size = Math.max(2, Math.abs(row.profitSum) / bars.peak * 100)}
          <div class="bb-bar" title={`${row.key}: ${fmtAmount(row.profitSum, 4, 2)}`}>
            <div class="bb-bar-half is-up">
              {#if row.profitSum > 0}<span style="height: {size}%"></span>{/if}
            </div>
            <div class="bb-bar-half is-down">
              {#if row.profitSum < 0}<span style="height: {size}%"></span>{/if}
            </div>
          </div>
        {/each}
      </div>
      <div class="mt-1.5 flex justify-between gap-4 text-xs bb-subtle">
        <span class="truncate">{bars.rows[0].key}</span>
        <span class="truncate">{bars.rows[bars.rows.length - 1].key}</span>
      </div>
    </Panel>
  {/if}

  {@render PerfTable(tabName === 'symbol' ? m.by_pair() : tabLabels.find(tab => tab.name === tabName)?.title ?? m.date(),
    tabName === 'symbol' ? m.pair() : m.date(), dataList, tabName === 'symbol')}

  <div class="grid gap-4 lg:grid-cols-2">
    {@render PerfTable(m.enter_reason(), m.enter_reason(), enterTags, false)}
    {@render PerfTable(m.exit_reason(), m.exit_reason(), exitTags, false)}
  </div>
</div>

<style>
  .bb-check {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    padding: 0.3125rem 0.375rem;
    border-radius: var(--radius-field);
    font-size: 0.8125rem;
    cursor: pointer;
  }
  .bb-check:hover { background: var(--bb-hover); }

  .bb-bars {
    display: flex;
    align-items: stretch;
    gap: 2px;
    height: 9rem;
  }
  .bb-bar {
    display: flex;
    flex: 1 1 0;
    flex-direction: column;
    min-width: 2px;
    max-width: 5rem;
  }
  .bb-bar:hover { background: var(--bb-hover); }
  .bb-bar-half { display: flex; flex: 1 1 0; min-height: 0; }
  .bb-bar-half.is-up { align-items: flex-end; border-bottom: 1px solid var(--color-base-300); }
  .bb-bar-half.is-down { align-items: flex-start; }
  .bb-bar-half > span { display: block; width: 100%; }
  .bb-bar-half.is-up > span { background: var(--bb-up); border-radius: 2px 2px 0 0; }
  .bb-bar-half.is-down > span { background: var(--bb-down); border-radius: 0 0 2px 2px; }
</style>
