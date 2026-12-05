<script lang="ts">
  import { onMount } from 'svelte';
  import { browser } from '$app/env';
  import { goto } from '$app/navigation';
  import { page } from '$app/state';
  import { getApi, postApi } from '$lib/netio';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { fmtDateStr, formatLogTimes } from '$lib/dateutil';
  import { displayTimezone } from '$lib/stores/timezone';
  import { site } from '$lib/stores/site';
  import { modals } from '$lib/stores/modals';
  import Icon from '$lib/Icon.svelte';
  import * as m from '$lib/paraglide/messages.js';
  import { paperDeployHref } from '$lib/backtest/research';

  const modeLabels = {
    data_download: m.wp15_download_task, data_import: m.task_import,
    build: m.task_build, backtest: m.backtest, optimize: m.optimize,
  };
  const interrupted = 6;
  const statusLabels = [m.task_unknown, m.opt_queued, m.opt_running, m.opt_done, m.opt_failed, m.opt_cancelled, m.task_interrupted];
  const statusColors = ['', 'badge-ghost', 'badge-info', 'badge-success', 'badge-error', 'badge-warning', 'badge-warning'];
  const stageLabels: Record<string, () => string> = {
    preparing: m.task_preparing, downloading: m.task_downloading, importing: m.task_importing,
    updating_ranges: m.task_updating_coverage,
    cancelling: m.task_cancelling, cancelled: m.opt_cancelled, completed: m.opt_done, failed: m.opt_failed,
    interrupted: m.task_interrupted,
  };
  const maintenanceErrors: Record<string, () => string> = {
    archive_read: m.task_archive_read, archive_invalid: m.task_archive_invalid,
    storage: m.task_storage_failed, exchange: m.task_exchange_failed, selection: m.task_selection_failed,
    timeout: m.task_timed_out, unknown: m.task_maintenance_failed,
  };
  type Task = {
    id: number; mode: keyof typeof modeLabels; status: number; progress: number; createAt: number;
    startAt?: number; stopAt?: number; strats?: string; periods?: string; pairs?: string;
    canCancel?: boolean; error?: string; log?: string; logPartial?: boolean;
    build?: { os: string; arch: string; name: string; artifact: boolean };
    maintenance?: { stage: string; records?: number; updated_at: number; failure?: string; failure_code?: string;
      exchange?: string; market?: string; archive?: string; events?: string[] };
  };

  const taskID = $derived(browser ? page.url.searchParams.get('id') ?? '' : '');
  const taskHref = (id: number | string) => localizeHref(`/tasks?id=${id}`);
  const label = (task: Task) => (modeLabels[task.mode] ?? m.task_unknown)();
  const stamp = (time: number) => fmtDateStr(time, 'YYYY-MM-DD HH:mm:ss', $displayTimezone);
  const percent = (progress: number) => `${Math.round(Math.min(1, Math.max(0, progress)) * 100)}%`;
  let mode = $state('');
  let status = $state(0);
  let tasks = $state<Task[]>([]);
  let selected = $state<Task>();
  let next = $state(0);
  let paged = false;
  let listBusy = $state(true);
  let detailBusy = $state(true);
  let cancelling = $state(false);
  let rerunning = $state(false);
  let listError = $state('');
  let detailError = $state('');
  let notice = $state('');
  let listRequest = 0;
  let detailRequest = 0;

  async function loadList(filters: { mode: string; status: number }, before = 0, background = false) {
    const request = ++listRequest;
    if (!background) listBusy = true;
    const res = await getApi('/dev/tasks', { ...filters, before });
    if (request !== listRequest) return;
    listBusy = false;
    if (res.code === 200) {
      tasks = before ? [...tasks, ...res.data.tasks] : res.data.tasks;
      next = res.data.next;
      paged = !!before || (background && paged);
      listError = '';
    } else {
      listError = m.task_list_error();
    }
  }

  async function loadDetail(id: string, background = false) {
    const request = ++detailRequest;
    if (!id) return;
    if (!background) detailBusy = true;
    const res = await getApi('/dev/task', { id });
    if (request !== detailRequest) return;
    detailBusy = false;
    if (res.code === 200) {
      selected = res.data;
      detailError = '';
    } else {
      detailError = res.code === 404 ? m.task_missing() : m.task_detail_error();
    }
  }

  $effect(() => { void loadList({ mode, status }); });
  $effect(() => {
    selected = undefined;
    detailError = '';
    notice = '';
    void loadDetail(taskID);
  });

  onMount(() => {
    const interval = setInterval(() => {
      if (taskID && !detailBusy && (selected?.status === 1 || selected?.status === 2)) void loadDetail(taskID, true);
      if (!listBusy && !paged) void loadList({ mode, status }, 0, true);
    }, 4000);
    return () => {
      clearInterval(interval);
      listRequest++;
      detailRequest++;
    };
  });

  async function copyLink(id: number) {
    const url = new URL(taskHref(id), page.url.href).href;
    try {
      await navigator.clipboard.writeText(url);
      notice = m.task_link_copied();
    } catch {
      notice = url;
    }
  }

  async function cancelTask(task: Task) {
    if (cancelling || !await modals.confirm(m.task_confirm_cancel({ id: task.id }))) return;
    cancelling = true;
    notice = '';
    const res = await postApi('/dev/cancel_task', { id: task.id });
    cancelling = false;
    if (String(task.id) === taskID) {
      if (res.code !== 200) notice = res.msg || m.task_detail_error();
      await loadDetail(taskID, true);
    }
    await loadList({ mode, status }, 0, true);
  }

  async function rerunBacktest(task: Task) {
    if (rerunning) return;
    rerunning = true;
    notice = '';
    try {
      const res = await postApi('/dev/rerun_backtest', { task_id: task.id });
      if (String(task.id) !== taskID) return;
      if (res.code === 200 && res.data?.id) await goto(taskHref(res.data.id));
      else notice = m.task_rerun_error();
    } finally {
      rerunning = false;
    }
  }

  function refresh() {
    void loadList({ mode, status });
    if (taskID) void loadDetail(taskID);
  }
</script>

<svelte:head><title>{m.task_center()} · BanBot</title></svelte:head>

<div class="mx-auto w-full max-w-screen-xl p-3 sm:p-6">
  <header class="mb-4 flex items-center justify-between gap-2">
    <h1 class="text-xl font-semibold">{m.task_center()}</h1>
    <button class="btn btn-ghost btn-sm" onclick={refresh}><Icon name="refresh" class="size-4" />{m.refresh()}</button>
  </header>

  <div class="grid min-w-0 gap-6 md:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
    <section class="min-w-0" class:hidden={!!taskID} class:md:block={!!taskID} aria-label={m.task_center()}>
      <div class="mb-2 grid grid-cols-2 gap-2">
        <select class="select select-sm w-full" aria-label={m.task_type()} bind:value={mode}>
          <option value="">{m.task_all_types()}</option>
          {#each Object.entries(modeLabels) as [type, title] (type)}
            <option value={type}>{title()}</option>
          {/each}
        </select>
        <select class="select select-sm w-full" aria-label={m.status()} bind:value={status}>
          <option value={0}>{m.any_status()}</option>
          {#each statusLabels.slice(1) as statusLabel, index (index)}
            <option value={index + 1}>{statusLabel()}</option>
          {/each}
        </select>
      </div>
      {#if listBusy && !tasks.length}
        <p class="p-3 text-sm" role="status">{m.loading()}</p>
      {:else if listError}
        <p class="alert alert-error" role="alert">{listError}</p>
      {:else if !tasks.length}
        <p class="p-3 text-sm opacity-70">{m.task_empty()}</p>
      {:else}
        <ul class="divide-y divide-base-300 border-y border-base-300">
          {#each tasks as task (task.id)}
            <li>
              <a href={taskHref(task.id)} class="block px-2 py-3 hover:bg-base-200"
                class:bg-base-200={taskID === String(task.id)} aria-current={taskID === String(task.id) ? 'page' : undefined}>
                <div class="flex flex-wrap items-center justify-between gap-1">
                  <span class="font-medium">{label(task)} <span class="font-mono text-xs opacity-70">#{task.id}</span></span>
                  <span class="badge badge-sm {statusColors[task.status] || ''}">{(statusLabels[task.status] ?? m.task_unknown)()}</span>
                </div>
                <p class="mt-1 text-xs opacity-70 [overflow-wrap:anywhere]">{task.strats || task.pairs || stamp(task.createAt)}</p>
              </a>
            </li>
          {/each}
        </ul>
        {#if next}
          <button class="btn btn-ghost btn-sm mt-2" disabled={listBusy} onclick={() => loadList({ mode, status }, next)}>{m.load_more()}</button>
        {/if}
      {/if}
    </section>

    <section class="min-w-0" aria-label={m.task_details()}>
      {#if taskID}
        <a href={localizeHref('/tasks')} class="btn btn-ghost btn-sm mb-2 md:hidden">{m.back()}</a>
        {#if detailError}
          <p class="alert alert-error" role="alert">{detailError}</p>
        {:else if detailBusy && !selected}
          <p class="text-sm" role="status">{m.loading()}</p>
        {:else if selected}
          {@const task = selected}
          <div class="flex flex-wrap items-baseline justify-between gap-2 border-b border-base-300 pb-2">
            <h2 class="font-semibold">{label(task)} <span class="font-mono">#{task.id}</span></h2>
            <span class="badge badge-sm {statusColors[task.status] || ''}">{(statusLabels[task.status] ?? m.task_unknown)()}</span>
          </div>
          <div class="my-3 flex flex-wrap gap-2">
            <button class="btn btn-outline btn-sm" onclick={() => copyLink(task.id)}>
              <Icon name="doc-copy" class="size-4" />{m.task_copy_link()}
            </button>
            {#if task.canCancel}
              <button class="btn btn-outline btn-error btn-sm" disabled={cancelling} onclick={() => cancelTask(task)}>
                <Icon name="x" class="size-4" />{m.cancel()}
              </button>
            {/if}
            {#if task.status === interrupted}
              {#if task.mode === 'backtest'}
                <button class="btn btn-outline btn-sm" disabled={rerunning} onclick={() => rerunBacktest(task)}>
                  <Icon name="refresh" class="size-4" />{rerunning ? m.loading() : m.task_rerun_backtest()}
                </button>
              {:else if task.mode === 'optimize'}
                <a class="btn btn-outline btn-sm" href={localizeHref('/optimize')}>{m.task_restart_optimize()}</a>
              {:else if task.maintenance}
                <a class="btn btn-outline btn-sm" href={localizeHref('/data')}>{m.task_open_data_tools()}</a>
              {/if}
            {/if}
          </div>
          {#if notice}<p role="status" class="my-2 text-sm [overflow-wrap:anywhere]">{notice}</p>{/if}
          {#if task.status === 2 || task.progress > 0}
            <div class="my-3 flex items-center gap-3">
              <progress class="progress progress-primary grow" value={task.progress} max={1} aria-label={m.task_progress()}></progress>
              <span class="text-xs tabular-nums">{percent(task.progress)}</span>
            </div>
          {/if}

          <h3 class="mt-4 mb-1 text-sm font-semibold">{m.task_inputs()}</h3>
          <dl class="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-sm [overflow-wrap:anywhere] [&_dt]:opacity-70">
            <dt>{m.wp15_download_submitted()}</dt><dd>{stamp(task.createAt)}</dd>
            {#if task.strats}<dt>{m.strategy()}</dt><dd>{task.strats}</dd>{/if}
            {#if task.pairs}<dt>{m.symbols()}</dt><dd>{task.pairs}</dd>{/if}
            {#if task.periods}<dt>{m.timeframe()}</dt><dd>{task.periods}</dd>{/if}
            {#if task.startAt && task.stopAt}<dt>{m.time_range()}</dt><dd>{stamp(task.startAt)} – {stamp(task.stopAt)}</dd>{/if}
            {#if task.build}<dt>{m.task_platform()}</dt><dd>{task.build.os}/{task.build.arch}</dd>{/if}
            {#if task.maintenance}
              {@const data = task.maintenance}
              {#if data.exchange || data.market}
                <dt>{m.task_market()}</dt><dd>{[data.exchange, data.market].filter(Boolean).join(' / ')}</dd>
              {/if}
              {#if data.archive}<dt>{m.task_archive()}</dt><dd>{data.archive}</dd>{/if}
              <dt>{m.task_stage()}</dt><dd>{(stageLabels[data.stage] ?? m.task_unknown)()}</dd>
              <dt>{m.task_records()}</dt><dd>{data.records ?? '—'}</dd>
              {#if data.updated_at}<dt>{m.task_updated()}</dt><dd>{stamp(data.updated_at)}</dd>{/if}
            {/if}
          </dl>
          {#if task.status === 4}
            <p class="alert alert-error my-3 text-sm [overflow-wrap:anywhere]" role="alert">
              {task.error || maintenanceErrors[task.maintenance?.failure_code ?? '']?.()
                || task.maintenance?.failure || m.task_failure_unavailable()}
            </p>
          {:else if task.status === interrupted}
            <p class="alert alert-warning my-3 text-sm" role="status">{m.task_interrupted_detail()}</p>
          {/if}

          <h3 class="mt-5 mb-1 text-sm font-semibold">{m.task_artifacts()}</h3>
          {#if task.mode === 'optimize'}
            <a class="link link-primary text-sm" href={localizeHref(`/optimize?id=${task.id}`)}>{m.task_trials()}</a>
          {:else if task.mode === 'backtest' && task.status === 3}
            <div class="flex flex-wrap gap-x-4 gap-y-2 text-sm">
              <a class="link link-primary" href={localizeHref(`/backtest/item?id=${task.id}`)}>{m.task_report()}</a>
              <a class="link link-primary" href={localizeHref(paperDeployHref(task.id))}>{m.research_paper_preview()}</a>
            </div>
          {:else if task.build?.artifact}
            <a class="link link-primary text-sm break-all" href={`${$site.apiHost.replace(/\/$/, '')}/api/dev/task_artifact?id=${task.id}`} download>
              {m.download()} {task.build.name}
            </a>
          {:else if task.maintenance && (task.status === 3 || (task.maintenance.records ?? 0) > 0)}
            <a class="link link-primary text-sm" href={localizeHref('/data')}>{m.task_data_output()}</a>
          {:else}
            <p class="text-sm opacity-70">{m.task_no_artifacts()}</p>
          {/if}

          <h3 class="mt-5 mb-1 text-sm font-semibold">{task.logPartial ? m.task_log_tail() : m.logs()}</h3>
          {#if task.log}
            <pre class="max-h-80 overflow-auto bg-base-200 p-3 text-xs whitespace-pre-wrap [overflow-wrap:anywhere]">{formatLogTimes(task.log, $displayTimezone)}</pre>
          {:else if task.maintenance?.events?.length}
            <ol class="list-decimal space-y-1 pl-6 text-sm">
              {#each task.maintenance.events as event}
                <li>{(stageLabels[event] ?? m.task_unknown)()}</li>
              {/each}
            </ol>
          {:else if task.maintenance}
            <p class="text-sm opacity-70">{m.task_maintenance_logs()}</p>
          {:else}
            <p class="text-sm opacity-70">{m.task_no_logs()}</p>
          {/if}
        {/if}
      {:else}
        <p class="hidden py-3 text-sm opacity-70 md:block">{m.task_select()}</p>
      {/if}
    </section>
  </div>
</div>
