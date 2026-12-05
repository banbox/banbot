<script lang="ts">
  import { untrack } from 'svelte';
  import { page } from '$app/state';
  import { readInspectionResult, resolveInspectionAccount, type InspectionState } from '../../../lib/dash/inspect';
  import { acc, activeAcc, ctx } from '$lib/dash/store';
  import { formatInstant } from '$lib/dateutil';
  import { getInspectResult } from '../../../lib/netio';
  import * as m from '../../../lib/paraglide/messages.js';
  import { getLocale, localizeHref } from '$lib/paraglide/runtime';
  import { site } from '$lib/stores/site';
  import { displayTimezone } from '$lib/stores/timezone';

  let result = $state<InspectionState>({ state: 'loading' });
  let refresh = $state(0);
  const apiReady = $derived($site.apiReady);
  const target = $derived(apiReady ? resolveInspectionAccount(page.url, $acc, $ctx.accounts) : undefined);
  const targetIsActive = $derived(target !== undefined && target.id === $acc.id);
  const labels = new Map<string, () => string>([
    ['market_stale', m.inspect_market_stale],
    ['data_gap', m.inspect_data_gap],
    ['strategy_stalled', m.inspect_strategy_stalled],
    ['reconciliation', m.inspect_reconciliation],
    ['circuit_breaker', m.inspect_circuit_breaker],
    ['order_pending', m.inspect_order_pending],
    ['audit_dropped', m.inspect_audit_dropped],
    ['disk_low', m.inspect_disk_low],
    ['log_unhealthy', m.inspect_log_unhealthy],
    ['node_unreachable', m.inspect_node_unreachable]
  ]);

  $effect(() => {
    void refresh;

    if (!apiReady) {
      result = { state: 'loading' };
      return;
    }
    if (!target) {
      result = { state: 'unregistered' };
      return;
    }
    if (!target.account || !target.token || !target.url) {
      result = { state: 'no-account' };
      return;
    }

    const selection = target;
    let active = true;
    result = { state: 'loading' };
    untrack(() => getInspectResult(selection)).then((response) => {
      if (active) result = readInspectionResult(response, selection.account);
    });
    return () => { active = false; };
  });

  function selectTarget() {
    if (!target) return;
    activeAcc(target);
    location.reload();
  }
</script>

<div class="space-y-5 p-4">
  <div class="flex flex-wrap items-center justify-between gap-2">
    <h1 class="text-xl font-semibold">{m.inspect_title()}</h1>
    <button type="button" class="btn btn-sm btn-ghost"
      disabled={result.state === 'loading' || result.state === 'no-account' || result.state === 'unregistered'}
      onclick={() => refresh += 1}>{m.refresh()}</button>
  </div>

  {#if result.state === 'report'}
    {@const { report } = result}
    <dl class="grid gap-3 border-y border-base-200 py-4 text-sm sm:grid-cols-3">
      <div class="min-w-0">
        <dt class="text-base-content/65">{m.inspect_node()}</dt>
        <dd class="mt-0.5 wrap-anywhere font-medium">{report.node}</dd>
      </div>
      <div class="min-w-0">
        <dt class="text-base-content/65">{m.account()}</dt>
        <dd class="mt-0.5 wrap-anywhere font-medium">{report.account}</dd>
      </div>
      <div class="min-w-0">
        <dt class="text-base-content/65">{m.inspect_snapshot_at()}</dt>
        <dd class="mt-0.5 wrap-anywhere font-medium tabular-nums">
          <time datetime={report.snapshot_at}>{formatInstant(Date.parse(report.snapshot_at), 'YYYY-MM-DD HH:mm:ss Z', $displayTimezone)}</time>
        </dd>
      </div>
    </dl>

    {#if report.summary}
      <section class="space-y-2">
        <h2 class="text-base font-semibold">{m.inspect_summary()}</h2>
        <p class="whitespace-pre-wrap wrap-anywhere text-sm">{report.summary}</p>
      </section>
    {/if}

    {#if !targetIsActive && (report.findings.some(item => item.path) || report.unavailable.some(item => item.path))}
      <div class="flex flex-wrap items-center gap-x-3 gap-y-2 text-sm">
        <p>{m.inspect_select_for_details()}</p>
        <button type="button" class="btn btn-outline btn-sm" onclick={selectTarget}>{m.inspect_select_account()}</button>
      </div>
    {/if}

    {#each [
      { title: m.inspect_findings(), items: report.findings, empty: m.inspect_no_findings() },
      { title: m.inspect_unavailable_checks(), items: report.unavailable, empty: m.inspect_no_unavailable() }
    ] as { title, items, empty }}
      <section class="space-y-2">
        <h2 class="text-base font-semibold">{title}</h2>
        {#if items.length}
          <ul class="divide-y divide-base-200 border-y border-base-200">
            {#each items as { code, count, path }}
              {@const label = labels.get(code)?.() ?? code}
              <li class="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1 py-2.5 text-sm">
                <span class="min-w-0 wrap-anywhere">{label}</span>
                <div class="flex flex-wrap items-baseline gap-x-3 gap-y-1">
                  <span class="tabular-nums">{m.inspect_count({ count: count.toLocaleString(getLocale()) })}</span>
                  {#if path && targetIsActive}
                    <a href={localizeHref(path)} class="link link-primary"
                      aria-label={m.inspect_details_for({ label })}>{m.details()}</a>
                  {/if}
                </div>
              </li>
            {/each}
          </ul>
        {:else}
          <p class="text-sm text-base-content/65">{empty}</p>
        {/if}
      </section>
    {/each}
  {:else if result.state === 'error'}
    <p role="alert" class="text-sm text-error">{m.inspect_load_error()}</p>
  {:else if result.state === 'unregistered'}
    <p role="status" class="text-sm text-base-content/65">{m.inspect_unregistered_account()}</p>
  {:else}
    <p role="status" class="text-sm text-base-content/65">
      {result.state === 'loading' ? m.loading() : result.state === 'no-account' ? m.inspect_no_account() : m.inspect_no_report()}
    </p>
  {/if}
</div>
