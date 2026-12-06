<script lang="ts">
  import { untrack } from 'svelte';
  import { page } from '$app/state';
  import { readInspectionResult, resolveInspectionAccount, type InspectionState } from '../../../lib/dash/inspect';
  import { acc, activeAcc, ctx } from '$lib/dash/store';
  import { fmtTime } from '$lib/dateutil';
  import { fmtAmount } from '$lib/common';
  import { getInspectResult } from '../../../lib/netio';
  import * as m from '../../../lib/paraglide/messages.js';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { site } from '$lib/stores/site';
  import { displayTimezone } from '$lib/stores/timezone';
  import Icon from '$lib/Icon.svelte';
  import { PageHeader, Panel, EmptyState, Kpi } from '$lib/ui';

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

  type Level = 'finding' | 'unchecked';
  let level = $state<Level | ''>('');
  const rows = $derived(result.state === 'report' ? [
    ...result.report.findings.map(item => ({ ...item, level: 'finding' as Level })),
    ...result.report.unavailable.map(item => ({ ...item, level: 'unchecked' as Level }))
  ] : []);
  const visibleRows = $derived(level ? rows.filter(row => row.level === level) : rows);
  const idle = $derived(result.state === 'loading' || result.state === 'no-account' || result.state === 'unregistered');

  function selectTarget() {
    if (!target) return;
    activeAcc(target);
    location.reload();
  }
</script>

<div class="bb-page bb-page-mid">
  <PageHeader title={m.inspect_title()}>
    {#snippet meta()}
      {#if result.state === 'report'}
        {#if result.report.findings.length}
          <span class="badge badge-soft badge-warning badge-sm">{m.inspect_findings()} {result.report.findings.length}</span>
        {:else}
          <span class="badge badge-soft badge-success badge-sm">{m.live_normal()}</span>
        {/if}
      {/if}
    {/snippet}
    {#snippet actions()}
      <button type="button" class="btn btn-sm" disabled={idle} onclick={() => refresh += 1}>
        <Icon name="refresh" class="size-4" />{m.refresh()}
      </button>
    {/snippet}
  </PageHeader>

  {#if result.state === 'report'}
    {@const { report } = result}
    <div class="bb-kpis">
      <Kpi label={m.inspect_findings()}>
        <span class:text-warning={report.findings.length > 0}>{report.findings.length}</span>
      </Kpi>
      <Kpi label={m.inspect_unavailable_checks()} value={report.unavailable.length} />
      <Kpi compact label={m.inspect_snapshot_at()}>
        <time class="whitespace-nowrap" datetime={report.snapshot_at}>{fmtTime(report.snapshot_at, $displayTimezone)}</time>
      </Kpi>
      <Kpi compact label={m.inspect_node()}><span>{report.node}</span></Kpi>
      <Kpi compact label={m.account()}><span>{report.account}</span></Kpi>
    </div>

    {#if report.summary}
      <Panel title={m.inspect_summary()}>
        <p class="max-w-[80ch] whitespace-pre-wrap wrap-anywhere text-sm">{report.summary}</p>
      </Panel>
    {/if}

    {#if !targetIsActive && (report.findings.some(item => item.path) || report.unavailable.some(item => item.path))}
      <div class="flex flex-wrap items-center gap-x-3 gap-y-2 rounded-md border border-base-300 bg-base-200 px-4 py-2.5 text-[0.8125rem]">
        <Icon name="info" class="size-4 shrink-0 text-info" />
        <p class="min-w-0 flex-1">{m.inspect_select_for_details()}</p>
        <button type="button" class="btn btn-sm" onclick={selectTarget}>{m.inspect_select_account()}</button>
      </div>
    {/if}

    <Panel title={m.inspect_findings()} count={visibleRows.length} flush>
      {#snippet actions()}
        <div class="join" role="group" aria-label={m.dash_log_level()}>
          {#each [
            { value: '', label: m.all(), count: rows.length },
            { value: 'finding', label: m.inspect_findings(), count: report.findings.length },
            { value: 'unchecked', label: m.inspect_unavailable_checks(), count: report.unavailable.length }
          ] as option (option.value)}
            <button type="button" class="btn btn-xs join-item" class:btn-active={level === option.value}
              aria-pressed={level === option.value} onclick={() => level = option.value as Level | ''}>
              {option.label}<span class="tabular-nums bb-subtle">{option.count}</span>
            </button>
          {/each}
        </div>
      {/snippet}
      {#if visibleRows.length}
        <table class="table table-sm">
          <thead>
            <tr>
              <th>{m.dash_log_level()}</th><th>{m.dash_inspect_check()}</th><th>{m.dash_inspect_code()}</th>
              <th class="num">{m.count()}</th><th class="w-0"><span class="sr-only">{m.details()}</span></th>
            </tr>
          </thead>
          <tbody>
            {#each visibleRows as { code, count, path, level: rowLevel }}
              {@const label = labels.get(code)?.() ?? code}
              <tr>
                <td>
                  <span class="badge badge-soft badge-sm whitespace-nowrap {rowLevel === 'finding' ? 'badge-warning' : ''}">
                    {rowLevel === 'finding' ? m.live_error() : m.dash_inspect_unchecked()}
                  </span>
                </td>
                <td class="min-w-40 wrap-anywhere">{label}</td>
                <td class="font-mono text-xs whitespace-nowrap bb-muted">{code}</td>
                <td class="num">{fmtAmount(count, 0)}</td>
                <td class="text-right">
                  {#if path && targetIsActive}
                    <a href={localizeHref(path)} class="btn btn-ghost btn-xs whitespace-nowrap"
                      aria-label={m.inspect_details_for({ label })}>{m.details()}<Icon name="chevron-right" class="size-3.5" /></a>
                  {/if}
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      {:else if level === 'unchecked'}
        <EmptyState title={m.inspect_no_unavailable()} />
      {:else}
        <EmptyState icon="check-circle" title={m.inspect_no_findings()}
          description={level === '' ? m.inspect_no_unavailable() : undefined} />
      {/if}
    </Panel>
  {:else if result.state === 'error'}
    <EmptyState tone="error" title={m.inspect_load_error()}>
      <button type="button" class="btn btn-sm" onclick={() => refresh += 1}>{m.refresh()}</button>
    </EmptyState>
  {:else if result.state === 'loading'}
    <div class="bb-kpis" role="status" aria-label={m.loading()}>
      {#each Array(5) as _}
        <div class="bb-kpi"><span class="skeleton h-3 w-20"></span><span class="skeleton mt-1.5 h-6 w-28"></span></div>
      {/each}
    </div>
  {:else}
    <EmptyState icon="pulse"
      title={result.state === 'unregistered' ? m.inspect_unregistered_account()
        : result.state === 'no-account' ? m.inspect_no_account() : m.inspect_no_report()}>
      {#if result.state !== 'unavailable'}<a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>{/if}
    </EmptyState>
  {/if}
</div>
