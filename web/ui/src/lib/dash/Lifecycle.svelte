<script lang="ts">
  import { onMount } from 'svelte';
  import * as m from '../paraglide/messages';
  import { getAccApi } from '../netio';
  import { displayTimezone } from '../stores/timezone';
  import { fmtTime } from '../dateutil';
  import { watchDashboard } from './events';
  import { Panel } from '$lib/ui';
  import { describeLifecycleRun, type LifecycleEvent, type LifecycleRun, type LifecycleScope, type LifecycleSnapshot } from './lifecycle';

  let snapshot = $state<LifecycleSnapshot | null>(null);
  let availability = $state<'loading' | 'ready' | 'unavailable'>('loading');
  const kinds = {
    startup: m.lifecycle_startup,
    disconnect: m.lifecycle_disconnect,
    recovery: m.lifecycle_recovery,
    error: m.live_error,
    stop_requested: m.lifecycle_stop_requested,
    cancel_orders: m.lifecycle_cancel_orders,
    order_finality: m.lifecycle_order_finality,
    positions: m.lifecycle_positions,
    stopped: m.lifecycle_stopped
  } satisfies Record<LifecycleEvent['kind'], () => string>;

  const results = {
    started: { label: m.lifecycle_started, color: 'bb-muted' },
    ok: { label: m.lifecycle_ok, color: 'text-success' },
    failed: { label: m.lifecycle_failed, color: 'text-error' },
    not_performed: { label: m.lifecycle_not_performed, color: 'text-warning' },
    unconfirmed: { label: m.lifecycle_unconfirmed, color: 'text-warning' },
    interrupted: { label: m.lifecycle_interrupted, color: 'text-warning' },
    unknown: { label: m.live_unknown, color: 'bb-muted' }
  } satisfies Record<LifecycleEvent['result'] | 'unknown', { label: () => string; color: string }>;

  onMount(() => watchDashboard(['lifecycle'], async (_, isCurrent) => {
    if (!isCurrent()) return;
    const response = await getAccApi('/lifecycle');
    if (!isCurrent()) return;
    if (response.code === 200 && response.robot) {
      snapshot = response as unknown as LifecycleSnapshot;
      availability = 'ready';
    } else {
      availability = 'unavailable';
    }
  }));
</script>

{#snippet timestamp(ms: number)}
  {@const value = new Date(ms)}
  {#if Number.isFinite(value.getTime())}
    <time class="whitespace-nowrap" datetime={value.toISOString()}>{fmtTime(ms, $displayTimezone)}</time>
  {:else}
    {m.live_unknown()}
  {/if}
{/snippet}

{#snippet steps(events: LifecycleEvent[], status: string)}
  <ol class="mt-2">
    {#each events as event, index}
      {@const kind = Object.hasOwn(kinds, event.kind) ? kinds[event.kind] : m.live_unknown}
      {@const result = Object.hasOwn(results, event.result) ? results[event.result] : results.unknown}
      <li class="bb-step">
        <span class="bb-step-dot {result.color}" aria-hidden="true"></span>
        <div class="min-w-0">
          <div class="flex flex-wrap items-baseline justify-between gap-x-3 text-[0.8125rem]">
            <span>{kind()}</span>
            <span class="text-xs font-medium {result.color}">{result.label()}</span>
          </div>
          <div class="flex flex-wrap gap-x-2 text-xs bb-subtle">
            {#if status === 'interrupted' && index === events.length - 1}
              <span class="font-medium bb-muted">{m.lifecycle_last_observed()}</span>
            {/if}
            {@render timestamp(event.at_ms)}
          </div>
        </div>
      </li>
    {/each}
  </ol>
{/snippet}

{#snippet run(title: string, value: LifecycleRun | null, previous: boolean)}
  <div class="min-w-0">
    <h4 class="mb-1.5 text-xs font-semibold bb-muted">{title}</h4>
    {#if value}
      {@const { status, events } = describeLifecycleRun(value, previous)}
      <dl class="bb-dl text-xs">
        <dt>{m.start_time()}</dt>
        <dd>{@render timestamp(value.started_ms)}</dd>
        <dt>{m.lifecycle_stop_time()}</dt>
        {#if status === 'stopped'}
          <dd>{@render timestamp(value.stopped_ms!)}</dd>
        {:else if status === 'interrupted'}
          <dd class="font-medium text-warning">{m.lifecycle_interrupted()}</dd>
        {:else}
          <dd>{m.live_unknown()}</dd>
        {/if}
      </dl>
      {#if events.length}
        {#if previous}
          <!-- 上次运行只保留结论，事件明细按需展开 -->
          <details class="mt-1.5">
            <summary class="cursor-pointer text-xs link link-primary">{m.dash_show_details()} ({events.length})</summary>
            {@render steps(events, status)}
          </details>
        {:else}
          {@render steps(events, status)}
        {/if}
      {:else}
        <p class="mt-2 text-xs bb-subtle">{m.lifecycle_no_events()}</p>
      {/if}
    {:else}
      <p class="text-xs bb-subtle">{m.lifecycle_no_run()}</p>
    {/if}
  </div>
{/snippet}

{#snippet scope(title: string, value: LifecycleScope)}
  <section class="bb-scope">
    <h3 class="mb-2 text-[0.8125rem] font-semibold">{title}</h3>
    <div class="grid gap-4 @xl:grid-cols-2">
      {@render run(m.lifecycle_current_run(), value.current, false)}
      {@render run(m.lifecycle_previous_run(), value.previous, true)}
    </div>
  </section>
{/snippet}

<Panel title={m.lifecycle_title()} flush>
  <div class="@container">
    {#if availability !== 'ready'}
      <p class="flex items-center gap-2 px-4 py-3 text-[0.8125rem] bb-muted" role="status">
        {#if availability === 'loading'}
          <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
        {:else}
          {snapshot ? m.lifecycle_stale() : m.lifecycle_unavailable()}
        {/if}
      </p>
    {/if}
    {#if snapshot}
      {@render scope(m.lifecycle_robot(), snapshot.robot)}
      {#if snapshot.owner}
        {@render scope(m.lifecycle_owner(), snapshot.owner)}
      {/if}
    {/if}
  </div>
</Panel>

<style>
  .bb-scope { padding: 0.75rem 1rem; }
  .bb-scope + .bb-scope, p + .bb-scope { border-top: 1px solid var(--color-base-300); }
  .bb-step {
    position: relative;
    display: grid;
    grid-template-columns: 0.5rem minmax(0, 1fr);
    gap: 0.625rem;
    padding-block: 0.3125rem;
  }
  /* 时间轴的连线：从当前节点连到下一个节点 */
  .bb-step:not(:last-child)::before {
    content: '';
    position: absolute;
    left: calc(0.25rem - 0.5px);
    top: 1.0625rem;
    bottom: -0.5rem;
    width: 1px;
    background: var(--color-base-300);
  }
  .bb-step-dot {
    width: 0.5rem;
    height: 0.5rem;
    margin-top: 0.4375rem;
    border-radius: 9999px;
    background: currentColor;
  }
</style>
