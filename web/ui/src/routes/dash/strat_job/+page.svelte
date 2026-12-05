<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { onMount } from 'svelte';
  import * as m from '$lib/paraglide/messages';
  import { getAccApi } from '$lib/netio';
  import { getOps, jobKey, remoteKey, runLiveAction, type JobControl } from '$lib/dash/ops';
  import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
  import { createReceiptSession, operationReceipt, type OperationReceipt } from '$lib/dash/operation-receipt';
  import { acc } from '$lib/dash/store';
  import { watchDashboard } from '$lib/dash/events';
  import Modal from '$lib/kline/Modal.svelte';
  import {fmtDateStrTZ} from '$lib/dateutil';
  import { page } from '$app/state';
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
  import { diagnosticFailure, readDiagnostics } from '$lib/dash/diagnostics';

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
  let jobs = $state<PairStgyTf[]>([]);
  let stratList = $state<StgyVer[]>([]);
  let showJobEdit = $state(false);
  let canWrite = $state(false);
  let controls = $state<Record<string, JobControl>>({});
  let activeJob = $state<JobControl>();
  let draft = $state<Record<string, number | undefined>>({});
  let busy = $state(false);
  const receiptSession = createReceiptSession();
  let jobReceipt = $state<{ key: string; action: 'params' | 'pause' | 'resume'; result: OperationReceipt }>();
  let receiptAction = $derived(jobReceipt?.action === 'params' ? m.live_job_parameters()
    : jobReceipt?.action === 'pause' ? m.live_pause_entry() : m.live_resume_entry());
  let paramAttempt: { body: string; key: string } | undefined;
  let request = 0;
  let dashboardAccount: typeof $acc | undefined;
  const linked = $derived(readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams()));
  let jobsStatus = $state<'loading' | 'ready' | ReturnType<typeof diagnosticFailure>>('loading');
  $effect(() => { selectedStrategy = linked.strategy ?? 'all'; });

  // 获取指定策略下的所有交易对信息
  function getPairsByStrategy(strategy: string) {
    const selectedJobs = jobs.filter(job => (!linked.pair || linked.pair === job.pair) &&
      (!linked.tf || linked.tf === job.tf));
    if (strategy === 'all') {
      // 按交易对分组，合并信息
      const pairGroups = selectedJobs.reduce((acc, job) => {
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
      return selectedJobs
        .filter(job => job.strategy === strategy)
        .sort((a, b) => a.pair.localeCompare(b.pair));
    }
  }

  async function loadData(isCurrent = () => true) {
    const account = $acc;
    const started = ++request;
    const [rsp, ops] = await Promise.all([getAccApi('/stg_jobs'), getOps()]);
    if (!isCurrent() || started !== request || account !== $acc) return;
    jobsStatus = rsp.code === 200 ? 'ready' : diagnosticFailure(rsp.code, rsp.msg);
    if(rsp.code === 200) {
      jobs = rsp.jobs ?? [];
      const strats: Record<string, number> = rsp.strats ?? {};
      stratList = Object.entries(strats).map(([name, version]) => ({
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
    if (jobReceipt?.key === jobKey(row)) jobReceipt = undefined;
    activeJob = row;
    draft = Object.fromEntries(row.params.map(param => [param.name, param.value]));
    showJobEdit = true;
  }

  async function saveParams() {
    if (!activeJob || busy || !canWrite) return;
    const { pair, tf, strategy, params } = activeJob;
    const key = jobKey(activeJob);
    const changes = params.filter(param => draft[param.name] !== param.value);
    if (!changes.length) {
      showJobEdit = false;
      return;
    }
    const payload = { pair, tf, strategy, params: Object.fromEntries(changes.map(param => [param.name, draft[param.name]])) };
    const body = JSON.stringify(payload);
    if (paramAttempt?.body !== body) paramAttempt = { body, key: remoteKey() };
    const isCurrent = receiptSession.capture();
    busy = true;
    try {
      const rsp = await runLiveAction('set_job_params', payload, paramAttempt.key);
      if (!isCurrent()) return;
      jobReceipt = { key, action: 'params', result: operationReceipt(rsp) };
      if (rsp.code !== 200) return;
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
    const isCurrent = receiptSession.capture();
    busy = true;
    try {
      const rsp = await runLiveAction('set_job_enabled', { pair, tf, strategy, enabled: !enabled }, remoteKey());
      if (!isCurrent()) return;
      jobReceipt = { key: jobKey(job), action: enabled ? 'pause' : 'resume', result: operationReceipt(rsp) };
      await loadData();
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    const unsubscribeReceipts = acc.subscribe(account => {
      if (!receiptSession.select(account)) return;
      jobReceipt = undefined;
      canWrite = false;
      showJobEdit = false;
      activeJob = undefined;
      paramAttempt = undefined;
    });
    const stop = watchDashboard(['jobs'], async (_, isCurrent) => {
      if (dashboardAccount !== $acc) {
        dashboardAccount = $acc;
        selectedStrategy = 'all';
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
    return () => { request++; receiptSession.select(); unsubscribeReceipts(); stop(); };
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
      <OperationReceiptView receipt={jobReceipt?.key === jobKey(activeJob) ? jobReceipt?.result : undefined}
        action={receiptAction} success={m.save_success()} />
      <div class="flex justify-end">
        <button class="btn btn-sm btn-primary" type="submit" disabled={busy || !canWrite}>{m.save()}</button>
      </div>
    </form>
  {/if}
</Modal>

<div class="px-4 pt-4">
  <DiagnosticLinks current="strat_job" selection={{ strategy: selectedStrategy === 'all' ? undefined : selectedStrategy }} />
</div>
<div class="bg-base-100 p-4 min-h-[600px] border border-base-200 flex flex-col gap-3 sm:flex-row">
  <!-- 左侧策略列表 -->
  <div class="min-w-0 sm:w-1/5 sm:border-r sm:border-base-200 sm:pr-4">
    <div class="flex flex-wrap gap-1 sm:block sm:space-y-1">
      <button 
        class="text-left px-3 py-2 rounded-lg text-sm transition-colors sm:w-full {selectedStrategy === 'all' ? 'bg-primary/90 text-primary-content' : 'hover:bg-base-200'}"
        onclick={() => selectedStrategy = 'all'}
      >{m.all()}</button>
      {#each stratList as stgy}
        <button 
          class="break-all text-left px-3 py-2 rounded-lg text-sm transition-colors sm:w-full {selectedStrategy === stgy.name ? 'bg-primary/90 text-primary-content' : 'hover:bg-base-200'}"
          onclick={() => selectedStrategy = stgy.name}
        >
          {stgy.name}
        </button>
      {/each}
    </div>
  </div>

  <!-- 右侧交易对列表 -->
  <div class="min-w-0 flex-1">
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
          {#if jobsStatus !== 'ready' || !getPairsByStrategy(selectedStrategy).length}
            <tr><td colspan={7}>
              {#if jobsStatus === 'loading'}<p role="status">{m.loading()}</p>
              {:else if jobsStatus === 'ready'}{m.no_data()}
              {:else}<DiagnosticError state={jobsStatus} />{/if}
            </td></tr>
          {/if}
          {#each getPairsByStrategy(selectedStrategy) as item}
            {@const control = selectedStrategy === 'all' ? undefined : controls[jobKey(item)]}
            <tr class="hover:bg-base-200/50 transition-colors">
              <td class="text-sm">
                <div class="font-mono">{item.pair}</div>
                <DiagnosticLinks current="strat_job" compact targets={['order', 'kline', 'series']}
                  selection={{ pair: item.pair, tf: item.tf || undefined, strategy: item.strategy || undefined,
                    sid: undefined, order_id: undefined }} />
              </td>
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
                  {#if (!showJobEdit || !activeJob || jobKey(activeJob) !== jobKey(item)) && jobReceipt?.key === jobKey(item)}
                    <OperationReceiptView receipt={jobReceipt?.result} action={receiptAction}
                      success={jobReceipt?.action === 'params' ? m.save_success()
                        : jobReceipt?.action === 'pause' ? m.live_entry_paused() : m.live_entry_enabled()} />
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
