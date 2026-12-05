<script lang="ts">
  import { page } from '$app/state';
  import { untrack } from 'svelte';
  import { getApi } from '$lib/netio';
  import { fmtDateStr } from '$lib/dateutil';
  import { displayTimezone } from '$lib/stores/timezone';
  import * as m from '$lib/paraglide/messages';
  import { localizeHref } from '$lib/paraglide/runtime';

  type Download = {
    id: number;
    status: number;
    progress: number;
    pairs: string;
    periods: string;
    createAt: number;
    startAt: number;
    stopAt: number;
  };
  const labels: Record<number, () => string> = {
    1: m.pending, 2: m.running, 3: m.wp15_download_done,
    4: m.wp15_download_failed, 5: m.wp15_download_cancelled, 6: m.task_interrupted
  };
  let task = $state<Download>();
  let failure = $state<'missing' | 'request'>();
  let loading = $state(false);
  let refresh = $state(0);
  const id = $derived(typeof window !== 'undefined' ? page.url.searchParams.get('id') ?? '' : '');

  $effect(() => {
    const currentID = id;
    void refresh;
    if (untrack(() => task && String(task.id) !== currentID)) task = undefined;
    failure = undefined;
    if (!/^[1-9]\d*$/.test(currentID)) {
      loading = false;
      failure = 'missing';
      return;
    }
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    loading = true;
    void load();
    async function load() {
      const response = await getApi('/dev/download_task', { id: currentID });
      if (!active) return;
      loading = false;
      if (response.code !== 200 || !response.data) {
        failure = response.code === 404 || response.code === 400 ? 'missing' : 'request';
        return;
      }
      const item = response.data as Download;
      task = item;
      if (item.status === 1 || item.status === 2) timer = setTimeout(load, 3000);
    }
    return () => {
      active = false;
      clearTimeout(timer);
    };
  });
</script>

<div class="mx-auto max-w-4xl space-y-5 p-4 sm:p-6">
  <a class="link link-primary text-sm" href={localizeHref('/data')}>{m.data()}</a>
  <div class="flex flex-wrap items-center justify-between gap-2">
    <h1 class="text-xl font-semibold">
      {m.wp15_download_task()}{#if task}<span class="ml-1 tabular-nums">#{task.id}</span>{/if}
    </h1>
    <div class="flex flex-wrap items-center gap-2">
      {#if task}
        <a class="btn btn-sm" href={localizeHref(`/tasks?id=${task.id}`)}>{m.details()}</a>
      {/if}
      <button type="button" class="btn btn-sm" disabled={loading || !id} onclick={() => refresh++}>{m.refresh()}</button>
    </div>
  </div>
  {#if failure}
    <p role="alert" class="text-sm text-error">{failure === 'missing' ? m.wp15_download_missing() : m.wp15_download_unavailable()}</p>
  {:else if loading && !task}
    <p role="status" class="text-sm">{m.loading()}</p>
  {/if}
  {#if task}
    <dl class="grid gap-x-6 gap-y-4 border-y border-base-200 py-4 text-sm sm:grid-cols-2">
      <div>
        <dt class="text-base-content/75">{m.status()}</dt>
        <dd class="mt-1 font-medium">
          {labels[task.status]?.() ?? m.live_unknown()}
          {#if task.progress > 0}<span class="tabular-nums">· {Math.round(task.progress * 100)}%</span>{/if}
        </dd>
      </div>
      <div>
        <dt class="text-base-content/75">{m.wp15_download_submitted()}</dt>
        <dd class="mt-1 tabular-nums">{fmtDateStr(task.createAt, undefined, $displayTimezone)}</dd>
      </div>
      <div>
        <dt class="text-base-content/75">{m.symbol()}</dt>
        <dd class="mt-1 wrap-anywhere">{task.pairs || '—'}</dd>
      </div>
      <div>
        <dt class="text-base-content/75">{m.timeframe()}</dt>
        <dd class="mt-1 wrap-anywhere">{task.periods || '—'}</dd>
      </div>
      <div>
        <dt class="text-base-content/75">{m.start_time()} ({$displayTimezone})</dt>
        <dd class="mt-1 tabular-nums">{fmtDateStr(task.startAt, undefined, $displayTimezone)}</dd>
      </div>
      <div>
        <dt class="text-base-content/75">{m.end_time()} ({$displayTimezone})</dt>
        <dd class="mt-1 tabular-nums">{fmtDateStr(task.stopAt, undefined, $displayTimezone)}</dd>
      </div>
    </dl>
    {#if task.status === 4}
      <p role="status" class="text-sm">{m.wp15_download_failed_detail()}</p>
    {:else if task.status === 6}
      <p role="status" class="text-sm">{m.task_interrupted_detail()}</p>
      <a class="btn btn-outline btn-sm" href={localizeHref('/data')}>{m.task_open_data_tools()}</a>
    {/if}
  {/if}
</div>
