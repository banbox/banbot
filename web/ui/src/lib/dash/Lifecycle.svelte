<script lang="ts">
  import { onMount } from 'svelte';
  import * as m from '../paraglide/messages';
  import { getLocale } from '../paraglide/runtime';
  import { getAccApi } from '../netio';
  import { displayTimezone } from '../stores/timezone';
  import { watchDashboard } from './events';
  import { describeLifecycleRun, type LifecycleEvent, type LifecycleRun, type LifecycleScope, type LifecycleSnapshot } from './lifecycle';

  let snapshot = $state<LifecycleSnapshot | null>(null);
  let availability = $state<'loading' | 'ready' | 'unavailable'>('loading');
  const date = $derived(new Intl.DateTimeFormat(getLocale(), {
    timeZone: $displayTimezone,
    year: 'numeric', month: 'short', day: 'numeric',
    hour: 'numeric', minute: '2-digit', second: '2-digit', timeZoneName: 'short'
  }));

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
    started: { label: m.lifecycle_started, color: 'text-base-content/75' },
    ok: { label: m.lifecycle_ok, color: 'text-success' },
    failed: { label: m.lifecycle_failed, color: 'text-error' },
    not_performed: { label: m.lifecycle_not_performed, color: 'text-warning' },
    unconfirmed: { label: m.lifecycle_unconfirmed, color: 'text-warning' },
    interrupted: { label: m.lifecycle_interrupted, color: 'text-warning' },
    unknown: { label: m.live_unknown, color: 'text-base-content/75' }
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
    <time datetime={value.toISOString()}>{date.format(value)}</time>
  {:else}
    {m.live_unknown()}
  {/if}
{/snippet}

{#snippet run(title: string, value: LifecycleRun | null, previous: boolean)}
  <div class="min-w-0 space-y-2">
    <h4 class="text-sm font-semibold">{title}</h4>
    {#if value}
      {@const { status, events } = describeLifecycleRun(value, previous)}
      <dl class="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-xs">
        <dt class="text-base-content/70">{m.start_time()}</dt>
        <dd>{@render timestamp(value.started_ms)}</dd>
        <dt class="text-base-content/70">{m.lifecycle_stop_time()}</dt>
        {#if status === 'stopped'}
          <dd>{@render timestamp(value.stopped_ms!)}</dd>
        {:else if status === 'interrupted'}
          <dd class="font-medium text-warning">{m.lifecycle_interrupted()}</dd>
        {:else}
          <dd>{m.live_unknown()}</dd>
        {/if}
      </dl>
      {#if events.length}
        <ol class="divide-y divide-base-200 border-s border-base-200 ps-3">
          {#each events as event, index}
            {@const kind = Object.hasOwn(kinds, event.kind) ? kinds[event.kind] : m.live_unknown}
            {@const result = Object.hasOwn(results, event.result) ? results[event.result] : results.unknown}
            <li class="py-1.5 text-sm">
              <div class="flex flex-wrap items-baseline gap-x-3">
                <span>{kind()}</span>
                <span class="text-xs font-medium {result.color}">{result.label()}</span>
              </div>
              <div class="flex flex-wrap gap-x-2 text-xs text-base-content/70">
                {#if status === 'interrupted' && index === events.length - 1}
                  <span class="font-medium">{m.lifecycle_last_observed()}</span>
                {/if}
                {@render timestamp(event.at_ms)}
              </div>
            </li>
          {/each}
        </ol>
      {:else}
        <p class="text-xs text-base-content/70">{m.lifecycle_no_events()}</p>
      {/if}
    {:else}
      <p class="text-sm text-base-content/70">{m.lifecycle_no_run()}</p>
    {/if}
  </div>
{/snippet}

{#snippet scope(title: string, value: LifecycleScope)}
  <section class="space-y-3 border-t border-base-200 py-3">
    <h3 class="font-medium">{title}</h3>
    <div class="grid gap-4 sm:grid-cols-2">
      {@render run(m.lifecycle_current_run(), value.current, false)}
      {@render run(m.lifecycle_previous_run(), value.previous, true)}
    </div>
  </section>
{/snippet}

<section class="space-y-2 rounded-lg border border-base-200 bg-base-100 px-4 pt-3">
  <h2 class="text-lg font-medium">{m.lifecycle_title()}</h2>
  {#if availability !== 'ready'}
    <p class="pb-3 text-sm text-base-content/75" role="status">
      {availability === 'loading' ? m.loading() : snapshot ? m.lifecycle_stale() : m.lifecycle_unavailable()}
    </p>
  {/if}
  {#if snapshot}
    {@render scope(m.lifecycle_robot(), snapshot.robot)}
    {#if snapshot.owner}
      {@render scope(m.lifecycle_owner(), snapshot.owner)}
    {/if}
  {/if}
</section>
