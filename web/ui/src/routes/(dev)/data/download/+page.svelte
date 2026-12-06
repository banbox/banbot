<script lang="ts">
  import { page } from '$app/state';
  import { untrack } from 'svelte';
  import { getApi } from '$lib/netio';
  import { fmtDateStr } from '$lib/dateutil';
  import { displayTimezone } from '$lib/stores/timezone';
  import * as m from '$lib/paraglide/messages';
  import { localizeHref } from '$lib/paraglide/runtime';
  import Icon from '$lib/Icon.svelte';
  import { PageHeader, Panel, EmptyState } from '$lib/ui';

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
  const tones: Record<number, string> = {
    2: 'badge-info', 3: 'badge-success', 4: 'badge-error', 6: 'badge-warning'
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

<div class="bb-page bb-page-narrow">
  <PageHeader title={task ? `${m.wp15_download_task()} #${task.id}` : m.wp15_download_task()}
    backHref={localizeHref('/data')} backLabel={m.nav_market_data()}>
    {#snippet meta()}
      {#if task}
        <span class="badge badge-sm badge-soft {tones[task.status] ?? ''}" aria-live="polite">
          {#if task.status === 2}<span class="loading loading-spinner loading-xs"></span>{/if}
          {labels[task.status]?.() ?? m.live_unknown()}
        </span>
      {/if}
    {/snippet}
    {#snippet actions()}
      <button type="button" class="btn btn-sm btn-ghost" disabled={loading || !id} onclick={() => refresh++}>
        <Icon name="refresh" class="size-4" />{m.refresh()}
      </button>
      <a class="btn btn-sm" href={localizeHref(task ? `/tasks?id=${task.id}` : '/tasks')}>{m.task_center()}</a>
    {/snippet}
  </PageHeader>

  {#if failure && !id}
    <Panel>
      <EmptyState icon="download" title={m.dr_download_idle()} description={m.dr_download_idle_desc()}>
        <a class="btn btn-sm" href={localizeHref('/data?tools=1')}>{m.task_open_data_tools()}</a>
        <a class="btn btn-sm" href={localizeHref('/data/series')}>{m.palette_series()}</a>
      </EmptyState>
    </Panel>
  {:else if failure}
    <Panel>
      <EmptyState tone="error" title={failure === 'missing' ? m.wp15_download_missing() : m.wp15_download_unavailable()}
        description={failure === 'missing' ? m.dr_download_idle_desc() : m.dr_retry_hint()}>
        {#if failure === 'request'}<button type="button" class="btn btn-sm" onclick={() => refresh++}>{m.refresh()}</button>{/if}
        <a class="btn btn-sm" href={localizeHref('/tasks')}>{m.task_center()}</a>
      </EmptyState>
    </Panel>
  {:else if loading && !task}
    <Panel>
      <div class="space-y-3" role="status" aria-label={m.loading()}>
        <div class="skeleton h-4 w-48"></div>
        <div class="skeleton h-4 w-72"></div>
        <div class="skeleton h-4 w-64"></div>
      </div>
    </Panel>
  {/if}
  {#if task}
    <Panel title={m.details()}>
      {#if task.status === 1 || task.status === 2}
        <div class="mb-4 flex items-center gap-3 text-sm">
          <span class="bb-muted">{m.dr_progress()}</span>
          <progress class="progress progress-primary h-1.5 flex-1" aria-label={m.dr_progress()}
            value={task.progress > 0 ? task.progress : undefined} max="1"></progress>
          <span class="num w-10">{Math.round(task.progress * 100)}%</span>
        </div>
      {/if}
      <dl class="bb-dl">
        <dt>{m.status()}</dt>
        <dd class="font-medium">
          {labels[task.status]?.() ?? m.live_unknown()}
          {#if task.progress > 0}<span class="tabular-nums">· {Math.round(task.progress * 100)}%</span>{/if}
        </dd>
        <dt>{m.wp15_download_submitted()}</dt>
        <dd>{fmtDateStr(task.createAt, undefined, $displayTimezone)}</dd>
        <dt>{m.symbol()}</dt>
        <dd>{task.pairs || '-'}</dd>
        <dt>{m.timeframe()}</dt>
        <dd>{task.periods || '-'}</dd>
        <dt>{m.start_time()} ({$displayTimezone})</dt>
        <dd>{fmtDateStr(task.startAt, undefined, $displayTimezone)}</dd>
        <dt>{m.end_time()} ({$displayTimezone})</dt>
        <dd>{fmtDateStr(task.stopAt, undefined, $displayTimezone)}</dd>
      </dl>
      {#if task.status === 4 || task.status === 6}
        <div class="mt-4 flex flex-wrap items-center gap-3 border-t border-base-300 pt-3 text-sm">
          <Icon name="alert" class="size-4 {task.status === 4 ? 'text-error' : 'text-warning'}" />
          <p role="status" class="min-w-0 flex-1">{task.status === 4 ? m.wp15_download_failed_detail() : m.task_interrupted_detail()}</p>
          {#if task.status === 6}
            <a class="btn btn-sm" href={localizeHref('/data?tools=1')}>{m.task_open_data_tools()}</a>
          {/if}
        </div>
      {:else if task.status === 3}
        <div class="mt-4 flex flex-wrap items-center gap-3 border-t border-base-300 pt-3 text-sm">
          <Icon name="check-circle" class="size-4 text-success" />
          <p class="min-w-0 flex-1">{m.wp15_download_done()}</p>
          <a class="btn btn-sm" href={localizeHref('/data')}>{m.nav_market_data()}</a>
        </div>
      {/if}
    </Panel>
  {/if}
</div>
