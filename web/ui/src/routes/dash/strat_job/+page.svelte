<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { onMount } from 'svelte';
  import { page } from '$app/state';
  import * as m from '../../../lib/paraglide/messages';
  import { getAccApi } from '$lib/netio';
  import { getOps, jobKey, remoteKey, runLiveAction, type JobControl } from '$lib/dash/ops';
  import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
  import { createReceiptSession, operationReceipt, type OperationReceipt } from '$lib/dash/operation-receipt';
  import { acc } from '$lib/dash/store';
  import { watchDashboard } from '$lib/dash/events';
  import Modal from '$lib/kline/Modal.svelte';
  import { fmtTime } from '$lib/dateutil';
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
  import { diagnosticFailure, readDiagnostics } from '$lib/dash/diagnostics';
  import { EmptyState, PageHeader, Panel } from '$lib/ui';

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
  const receiptSession = createReceiptSession();
  let jobReceipt = $state<{ key: string; action: 'params' | 'pause' | 'resume'; result: OperationReceipt }>();
  let receiptAction = $derived(jobReceipt?.action === 'params' ? m.live_job_parameters()
    : jobReceipt?.action === 'pause' ? m.live_pause_entry() : m.live_resume_entry());
  let paramAttempt: { body: string; key: string } | undefined;
  let request = 0;
  let dashboardAccount: typeof $acc | undefined;
  const linked = $derived(readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams()));
  let jobsStatus = $state<'loading' | 'ready' | ReturnType<typeof diagnosticFailure>>('loading');
  function restoreSelection() {
    selectedStrategy = linked.strategy ?? 'all';
    selectedPair = linked.pair ?? '';
    selectedTimeframe = linked.tf ?? '';
  }

  $effect(restoreSelection);

  function selectStrategy(strategy: string) {
    selectedStrategy = strategy;
    selectedPair = '';
    selectedTimeframe = '';
  }

  // 一行一个任务（币对 + 周期 + 策略），按策略分组；每行都带各自的入场开关与参数
  const visibleJobs = $derived(jobs.filter(job =>
    (selectedStrategy === 'all' || job.strategy === selectedStrategy) &&
    (!selectedPair || selectedPair === job.pair) &&
    (!selectedTimeframe || selectedTimeframe === job.tf)));
  const groups = $derived.by(() => {
    const byStrategy = new Map<string, PairStgyTf[]>();
    for (const job of visibleJobs) {
      const rows = byStrategy.get(job.strategy);
      if (rows) rows.push(job);
      else byStrategy.set(job.strategy, [job]);
    }
    return [...byStrategy].sort(([a], [b]) => a.localeCompare(b)).map(([name, rows]) => ({
      name,
      version: stratList.find(item => item.name === name)?.version,
      rows: rows.sort((a, b) => a.pair.localeCompare(b.pair) || a.tf.localeCompare(b.tf))
    }));
  });
  const strategyOptions = $derived(selectedStrategy === 'all' || stratList.some(item => item.name === selectedStrategy)
    ? stratList.map(item => item.name)
    : [selectedStrategy, ...stratList.map(item => item.name)]);

  async function loadData(isCurrent = () => true) {
    const account = $acc;
    const started = ++request;
    const [rsp, ops] = await Promise.all([getAccApi('/stg_jobs'), getOps()]);
    if (!isCurrent() || started !== request || account !== $acc) return;
    jobsStatus = rsp.code === 200 ? 'ready' : diagnosticFailure(rsp.code, rsp.msg);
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
    return () => { request++; receiptSession.select(); unsubscribeReceipts(); stop(); };
  });
</script>

<Modal title={m.live_job_parameters()} bind:show={showJobEdit} width={520} buttons={[]}>
  {#if activeJob}
    <p class="mb-3 text-[0.8125rem] bb-muted wrap-anywhere">{activeJob.pair} · {activeJob.tf} · {activeJob.strategy}</p>
    <form class="flex flex-col gap-3" onsubmit={event => { event.preventDefault(); saveParams(); }}>
      <div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
        {#each activeJob.params as param (param.name)}
          <label class="flex flex-col gap-1 text-sm">
            <span class="bb-muted wrap-anywhere">{param.name}</span>
            <input class="input input-sm w-full" type="number" min={param.min} max={param.max}
              step={param.integer ? 1 : 'any'} bind:value={draft[param.name]} required />
            <span class="text-xs bb-subtle">{m.dashm_param_range({ min: param.min, max: param.max })}</span>
          </label>
        {/each}
      </div>
      <OperationReceiptView receipt={jobReceipt?.key === jobKey(activeJob) ? jobReceipt?.result : undefined}
        action={receiptAction} success={m.save_success()} />
      <div class="flex justify-end gap-2">
        <button class="btn btn-sm btn-ghost" type="button" onclick={() => showJobEdit = false}>{m.cancel()}</button>
        <button class="btn btn-sm btn-primary" type="submit" disabled={busy || !canWrite}>{m.save()}</button>
      </div>
    </form>
  {/if}
</Modal>

<div class="bb-page">
  <PageHeader title={m.strat_job()}>
    <DiagnosticLinks current="strat_job" selection={{
      strategy: selectedStrategy === 'all' ? undefined : selectedStrategy,
      pair: selectedPair || undefined, tf: selectedTimeframe || undefined
    }} />
  </PageHeader>

  <Panel title={m.strat_job()} count={jobsStatus === 'ready' ? visibleJobs.length : undefined} flush>
    {#snippet actions()}
      {#if selectedPair || selectedTimeframe}
        <span class="badge badge-soft gap-1 wrap-anywhere">
          {[selectedPair, selectedTimeframe].filter(Boolean).join(' · ')}
        </span>
        <button type="button" class="btn btn-ghost btn-xs" onclick={() => selectStrategy(selectedStrategy)}>
          {m.palette_clear_filter()}
        </button>
      {/if}
      <select class="select select-sm w-48 max-w-full" aria-label={m.strategy()} value={selectedStrategy}
        onchange={event => selectStrategy(event.currentTarget.value)}>
        <option value="all">{m.all()} · {m.strategy()}</option>
        {#each strategyOptions as name (name)}
          <option value={name}>{name}</option>
        {/each}
      </select>
    {/snippet}

    {#if jobsStatus === 'loading'}
      <div class="flex flex-col gap-2.5 px-4 py-4" role="status" aria-label={m.loading()}>
        <span class="skeleton h-4 w-full"></span><span class="skeleton h-4 w-5/6"></span><span class="skeleton h-4 w-2/3"></span>
      </div>
    {:else if jobsStatus !== 'ready'}
      <div class="px-4 py-6"><DiagnosticError state={jobsStatus} /></div>
    {:else if !groups.length}
      <EmptyState icon="square-stack-3" title={m.dashm_jobs_empty_title()} description={m.dashm_jobs_empty_desc()}>
        {#if selectedStrategy !== 'all' || selectedPair || selectedTimeframe}
          <button type="button" class="btn btn-sm" onclick={() => selectStrategy('all')}>{m.palette_clear_filter()}</button>
        {/if}
      </EmptyState>
    {:else}
      <table class="table table-sm">
        <thead>
          <tr>
            <th>{m.pair()}</th>
            <th>{m.timeframe()}</th>
            <th class="num">{m.price()}</th>
            <th class="num">{m.order_num()}</th>
            <th>{m.recent_time()} ({$displayTimezone})</th>
            <th>{m.status()}</th>
            <th>{m.live_job_parameters()}</th>
            <th class="w-0"><span class="sr-only">{m.actions()}</span></th>
          </tr>
        </thead>
        {#each groups as group (group.name)}
          <tbody>
            <tr class="bb-group-row">
              <th colspan="8" scope="rowgroup">
                <span class="text-[0.8125rem] font-semibold text-base-content wrap-anywhere">{group.name}</span>
                {#if group.version !== undefined}<span class="ml-1.5 font-normal bb-subtle">v{group.version}</span>{/if}
                <span class="ml-3 font-normal bb-subtle">{m.dashm_jobs_count({ num: group.rows.length })}</span>
              </th>
            </tr>
            {#each group.rows as item (jobKey(item))}
              {@const control = controls[jobKey(item)]}
              <tr>
                <td>
                  <div class="font-medium">{item.pair}</div>
                  <DiagnosticLinks current="strat_job" compact targets={['order', 'kline', 'series']}
                    selection={{ pair: item.pair, tf: item.tf || undefined, strategy: item.strategy || undefined,
                      sid: undefined, order_id: undefined }} />
                </td>
                <td class="bb-muted">{item.tf}</td>
                <td class="num">{item.price}</td>
                <td class="num">{item.odNum}</td>
                <td class="whitespace-nowrap">{fmtTime(item.lastBarMS, $displayTimezone)}</td>
                <td>
                  {#if control}
                    <span class="badge badge-soft badge-sm {control.enabled ? 'badge-success' : 'badge-warning'}">
                      {control.enabled ? m.live_entry_enabled() : m.live_entry_paused()}
                    </span>
                  {:else}
                    <span class="bb-subtle">-</span>
                  {/if}
                </td>
                <td class="max-w-[22rem]">
                  {#if control?.params.length}
                    <div class="flex flex-wrap gap-x-3 gap-y-0.5 font-mono text-xs bb-muted">
                      {#each control.params as param (param.name)}
                        <span class="wrap-anywhere">{param.name}={param.value}</span>
                      {/each}
                    </div>
                  {:else}
                    <span class="bb-subtle">-</span>
                  {/if}
                </td>
                <td class="text-right">
                  {#if canWrite && control}
                    <div class="flex justify-end gap-1 whitespace-nowrap">
                      {#if control.can_edit}
                        <button class="btn btn-ghost btn-xs" disabled={busy} onclick={() => editJobArgs(control)}>{m.edit()}</button>
                      {/if}
                      {#if control.can_toggle}
                        <button class="btn btn-ghost btn-xs" disabled={busy} onclick={() => toggleJob(control)}>
                          {control.enabled ? m.live_pause_entry() : m.live_resume_entry()}
                        </button>
                      {/if}
                    </div>
                  {/if}
                  {#if (!showJobEdit || !activeJob || jobKey(activeJob) !== jobKey(item)) && jobReceipt?.key === jobKey(item)}
                    <div class="min-w-48 text-left">
                      <OperationReceiptView receipt={jobReceipt?.result} action={receiptAction}
                        success={jobReceipt?.action === 'params' ? m.save_success()
                          : jobReceipt?.action === 'pause' ? m.live_entry_paused() : m.live_entry_enabled()} />
                    </div>
                  {/if}
                </td>
              </tr>
            {/each}
          </tbody>
        {/each}
      </table>
    {/if}
  </Panel>
</div>

<style>
  .bb-group-row > th {
    background: var(--color-base-200);
    text-transform: none;
    letter-spacing: 0;
  }
</style>
