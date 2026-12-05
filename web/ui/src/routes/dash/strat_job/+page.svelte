<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { onMount } from 'svelte';
  import { page } from '$app/state';
  import * as m from '../../../lib/paraglide/messages';
  import { getAccApi } from '$lib/netio';
  import { alerts } from '$lib/stores/alerts';
  import { getOps, jobKey, remoteKey, runLiveAction, type JobControl } from '$lib/dash/ops';
  import { acc } from '$lib/dash/store';
  import { watchDashboard } from '$lib/dash/events';
  import Modal from '$lib/kline/Modal.svelte';
  import {fmtDateStrTZ} from '$lib/dateutil';

  interface StgyVer {
    name: string;
    version: number;
  }

  interface PairStgyTf {
    pair: string;
    strategy: string;
    tf: string;
    price: number;
    odNum: number;
    lastBarMS: number;
  }

  let selectedStrategy = $state('all');
  let selectedPair = $state('');
  let selectedTimeframe = $state('');
  let jobs = $state<PairStgyTf[]>([]);
  let stratList = $state<StgyVer[]>([]);
  let showJobEdit = $state(false);
  let canWrite = $state(false);
  let controls = $state<Record<string, JobControl>>({});
  let activeJob = $state<JobControl>();
  let draft = $state<Record<string, number | undefined>>({});
  let busy = $state(false);
  let paramAttempt: { body: string; key: string } | undefined;
  let request = 0;
  let dashboardAccount: typeof $acc | undefined;

  function restoreSelection() {
    selectedStrategy = page.url.searchParams.get('strategy') || 'all';
    selectedPair = page.url.searchParams.get('pair') || '';
    selectedTimeframe = page.url.searchParams.get('tf') || '';
  }

  $effect(restoreSelection);

  function selectStrategy(strategy: string) {
    selectedStrategy = strategy;
    selectedPair = '';
    selectedTimeframe = '';
  }

  // 获取指定策略下的所有交易对信息
  function getPairsByStrategy(strategy: string) {
    if (strategy === 'all') {
      // 按交易对分组，合并信息
      const pairGroups = jobs.reduce((acc, job) => {
        if (!acc[job.pair]) {
          acc[job.pair] = {
            pair: job.pair,
            tfs: new Set([job.tf]),
            price: job.price,
            totalOdNum: job.odNum,
            lastBarMS: job.lastBarMS,
            strategies: new Set([job.strategy])
          };
        } else {
          acc[job.pair].tfs.add(job.tf);
          acc[job.pair].totalOdNum += job.odNum;
          acc[job.pair].lastBarMS = Math.max(job.lastBarMS, acc[job.pair].lastBarMS);
          acc[job.pair].strategies.add(job.strategy);
        }
        return acc;
      }, {} as Record<string, any>);

      return Object.values(pairGroups)
        .map(group => ({
          ...group,
          tfs: Array.from(group.tfs).join(', '),
          strategies: Array.from(group.strategies),
          strategyCount: group.strategies.size
        }))
        .sort((a, b) => a.pair.localeCompare(b.pair));
    } else {
      // 返回特定策略的jobs，按pair排序
      return jobs
        .filter(job => job.strategy === strategy && (!selectedPair || job.pair === selectedPair) &&
          (!selectedTimeframe || job.tf === selectedTimeframe))
        .sort((a, b) => a.pair.localeCompare(b.pair));
    }
  }

  async function loadData(isCurrent = () => true) {
    const account = $acc;
    const started = ++request;
    const [rsp, ops] = await Promise.all([getAccApi('/stg_jobs'), getOps()]);
    if (!isCurrent() || started !== request || account !== $acc) return;
    if(rsp.code === 200) {
      jobs = rsp.jobs ?? [];
      const strats: Record<string, number> = rsp.strats ?? {};
      const accountStrategies = new Set(jobs.map(job => job.strategy));
      stratList = Object.entries(strats).filter(([name]) => accountStrategies.has(name)).map(([name, version]) => ({
        name,
        version
      }));
    }
    canWrite = ops.code === 200 && ops.can_write === true;
    controls = ops.code === 200
      ? Object.fromEntries((ops.jobs as JobControl[]).map(item => [jobKey(item), item]))
      : {};
  }

  function editJobArgs(row: JobControl) {
    activeJob = row;
    draft = Object.fromEntries(row.params.map(param => [param.name, param.value]));
    showJobEdit = true;
  }

  async function saveParams() {
    if (!activeJob || busy || !canWrite) return;
    const { pair, tf, strategy, params } = activeJob;
    const changes = params.filter(param => draft[param.name] !== param.value);
    if (!changes.length) {
      showJobEdit = false;
      return;
    }
    const payload = { pair, tf, strategy, params: Object.fromEntries(changes.map(param => [param.name, draft[param.name]])) };
    const body = JSON.stringify(payload);
    if (paramAttempt?.body !== body) paramAttempt = { body, key: remoteKey() };
    busy = true;
    try {
      const rsp = await runLiveAction('set_job_params', payload, paramAttempt.key);
      if (rsp.code !== 200) {
        alerts.error(rsp.msg || m.live_operation_failed());
        return;
      }
      paramAttempt = undefined;
      showJobEdit = false;
      await loadData();
    } finally {
      busy = false;
    }
  }

  async function toggleJob(job: JobControl) {
    if (!canWrite || busy) return;
    const { pair, tf, strategy, enabled } = job;
    busy = true;
    try {
      const rsp = await runLiveAction('set_job_enabled', { pair, tf, strategy, enabled: !enabled }, remoteKey());
      if (rsp.code !== 200) alerts.error(rsp.msg || m.live_operation_failed());
      await loadData();
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    const stop = watchDashboard(['jobs'], async (_, isCurrent) => {
      if (dashboardAccount !== $acc) {
        dashboardAccount = $acc;
        restoreSelection();
        jobs = [];
        stratList = [];
        canWrite = false;
        controls = {};
        showJobEdit = false;
        activeJob = undefined;
        paramAttempt = undefined;
      }
      await loadData(isCurrent);
    });
    return () => { request++; stop(); };
  });
</script>

<Modal title={m.live_job_parameters()} bind:show={showJobEdit} width={520} buttons={[]}>
  {#if activeJob}
    <p class="mb-3 break-all font-mono text-sm">{activeJob.pair} · {activeJob.tf} · {activeJob.strategy}</p>
    <form class="space-y-3" onsubmit={event => { event.preventDefault(); saveParams(); }}>
      {#each activeJob.params as param (param.name)}
        <label class="fieldset">
          <span class="label break-all">{param.name} ({param.min} – {param.max})</span>
          <input class="input input-sm w-full" type="number" min={param.min} max={param.max}
            step={param.integer ? 1 : 'any'} bind:value={draft[param.name]} required />
        </label>
      {/each}
      <div class="flex justify-end">
        <button class="btn btn-sm btn-primary" type="submit" disabled={busy || !canWrite}>{m.save()}</button>
      </div>
    </form>
  {/if}
</Modal>

<div class="bg-base-100 p-2 sm:p-4 min-h-[600px] border border-base-200 flex flex-col gap-2 md:flex-row">
  <!-- 左侧策略列表 -->
  <div class="min-w-0 md:w-1/5 md:pr-4 md:border-r border-base-200">
    <div class="flex flex-wrap gap-1 md:block md:space-y-1">
      <button 
        class="md:w-full text-left px-3 py-2 rounded-lg text-sm transition-colors {selectedStrategy === 'all' ? 'bg-primary/90 text-primary-content' : 'hover:bg-base-200'}"
        onclick={() => selectStrategy('all')}
      >{m.all()}</button>
      {#each stratList as stgy}
        <button 
          class="max-w-full break-all md:w-full text-left px-3 py-2 rounded-lg text-sm transition-colors {selectedStrategy === stgy.name ? 'bg-primary/90 text-primary-content' : 'hover:bg-base-200'}"
          onclick={() => selectStrategy(stgy.name)}
        >
          {stgy.name}
        </button>
      {/each}
    </div>
  </div>

  <!-- 右侧交易对列表 -->
  <div class="min-w-0 flex-1">
    {#if selectedPair || selectedTimeframe}
      <div class="flex flex-wrap items-center gap-2 px-2 py-1 text-sm">
        <span class="break-all font-mono">{[selectedPair, selectedTimeframe].filter(Boolean).join(' · ')}</span>
        <button type="button" class="btn btn-ghost btn-xs" onclick={() => selectStrategy(selectedStrategy)}>{m.palette_clear_filter()}</button>
      </div>
    {/if}
    <div class="overflow-x-auto">
      <table class="table table-sm">
        <thead>
          <tr>
            <th class="bg-base-200/30 font-medium text-sm">{m.pair()}</th>
            <th class="bg-base-200/30 font-medium text-sm">{m.timeframe()}</th>
            <th class="bg-base-200/30 font-medium text-sm text-right">{m.price()}</th>
            <th class="bg-base-200/30 font-medium text-sm text-right">{m.order_num()}</th>
            <th class="bg-base-200/30 font-medium text-sm text-right">{m.recent_time()}({$displayTimezone})</th>
            {#if selectedStrategy !== 'all'}
              <th class="bg-base-200/30 font-medium text-sm">{m.settings()}</th>
              <th class="bg-base-200/30 font-medium text-sm">{m.actions()}</th>
            {:else}
              <th class="bg-base-200/30 font-medium text-sm">{m.strategy()}</th>
            {/if}
          </tr>
        </thead>
        <tbody>
          {#each getPairsByStrategy(selectedStrategy) as item}
            {@const control = selectedStrategy === 'all' ? undefined : controls[jobKey(item)]}
            <tr class="hover:bg-base-200/50 transition-colors">
              <td class="text-sm font-mono">{item.pair}</td>
              <td class="text-sm">{item.tf || item.tfs}</td>
              <td class="text-sm font-mono text-right">{item.price}</td>
              <td class="text-sm font-mono text-right">{item.odNum ?? item.totalOdNum}</td>
              <td class="text-sm font-mono text-right">{fmtDateStrTZ(item.lastBarMS, undefined, $displayTimezone)}</td>
              {#if selectedStrategy !== 'all'}
                <td class="text-sm text-base-content/70">
                  {#if control}
                    <div>{control.enabled ? m.live_entry_enabled() : m.live_entry_paused()}</div>
                    {#each control.params as param (param.name)}
                      <div class="font-mono">{param.name} = {param.value}</div>
                    {/each}
                  {/if}
                </td>
                <td>
                  {#if canWrite && control}
                    <div class="flex flex-wrap gap-2">
                      {#if control.can_edit}
                        <button class="btn btn-xs btn-primary" disabled={busy} onclick={() => editJobArgs(control)}>{m.edit()}</button>
                      {/if}
                      {#if control.can_toggle}
                        <button class="btn btn-xs btn-outline" disabled={busy} onclick={() => toggleJob(control)}>
                          {control.enabled ? m.live_pause_entry() : m.live_resume_entry()}
                        </button>
                      {/if}
                    </div>
                  {/if}
                </td>
              {:else}
                <td class="text-sm">
                  <div title={item.strategies.join(', ')}>
                    {item.strategyCount}
                  </div>
                </td>
              {/if}
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  </div>
</div>
