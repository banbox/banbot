<script lang="ts">
  import { onMount } from 'svelte';
  import * as m from '$lib/paraglide/messages';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtTime } from '$lib/dateutil';
  import { fmtAmount } from '$lib/common';
  import { getRiskSummary, watchDashboard, type RiskSummary } from '$lib/dash/events';
  import { PageHeader, Panel, EmptyState, Kpi } from '$lib/ui';

  let risk = $state<RiskSummary | null>(null);
  let loaded = $state(false);
  const percent = (value: number | null) => value === null ? '-' : `${fmtAmount(value * 100, 2)}%`;
  // 名义金额未知的持仓排在前面，其余保持后端顺序
  const positions = $derived(risk?.positions
    ? [...risk.positions].sort((a, b) => Number(a.notional !== null) - Number(b.notional !== null)) : null);
  const unknownPositions = $derived(positions?.filter(position => position.notional === null).length ?? 0);

  onMount(() => watchDashboard(['balance'], async (_, isCurrent) => {
    if (!isCurrent()) return;
    const next = await getRiskSummary();
    if (isCurrent()) {
      risk = next;
      loaded = true;
    }
  }));
</script>

<div class="bb-page">
  <PageHeader title={m.exec_risk_title()}>
    {#snippet meta()}
      {#if risk}
        <span class="badge badge-soft badge-sm {risk.entry_enabled === null ? '' : risk.entry_enabled ? 'badge-success' : 'badge-warning'}">
          {risk.entry_enabled === null ? m.live_unknown() : risk.entry_enabled ? m.allow_entry() : m.exec_entry_paused()}
        </span>
      {/if}
    {/snippet}
    {#snippet actions()}
      <a class="btn btn-sm btn-ghost" href={localizeHref('/dash/exec')}>{m.exec_title()}</a>
      <a class="btn btn-sm btn-ghost" href={localizeHref('/dash/approvals')}>{m.approvals_title()}</a>
      <a class="btn btn-sm btn-ghost" href={localizeHref('/dash/audit')}>{m.live_audit()}</a>
    {/snippet}
  </PageHeader>

  {#if risk}
    <div class="bb-kpis">
      <Kpi compact label={m.entry_status()}>
        <span class:text-warning={risk.entry_enabled === false}>
          {risk.entry_enabled === null ? m.live_unknown() : risk.entry_enabled ? m.allow_entry() : m.exec_entry_paused()}
        </span>
        {#if risk.entry_until_ms > Date.now()}
          <!-- 恢复时间整体不折行；格子过窄时只在说明与时间之间换行 -->
          <span class="block text-xs font-normal bb-muted">
            {m.exec_entry_until()}
            <time class="whitespace-nowrap" title={fmtTime(risk.entry_until_ms, $displayTimezone)}>{fmtTime(risk.entry_until_ms, $displayTimezone, true)}</time>
          </span>
        {/if}
      </Kpi>
      <Kpi label={m.exec_gross_exposure()} value={fmtAmount(risk.gross_exposure)}
        sub={risk.gross_exposure === null ? undefined : risk.currency} />
      <Kpi label={m.exec_margin_used()}
        value={fmtAmount(risk.margin_used)}
        sub={risk.margin_used === null ? undefined : risk.currency} />
      <Kpi label={m.exec_daily_drawdown()} value={percent(risk.daily_drawdown)} />
      <Kpi label={m.exec_account_drawdown()} value={percent(risk.account_drawdown)} />
    </div>

    <Panel title={m.exec_exposure_by_instrument()} count={positions?.length} flush>
      {#snippet actions()}
        {#if unknownPositions}
          <span class="badge badge-soft badge-warning badge-sm">{m.exec_notional()} {m.live_unknown()} {unknownPositions}</span>
        {/if}
      {/snippet}
      {#if positions?.length}
        <div class="bb-scroll-x max-h-[70vh] overflow-auto">
          <table class="table table-sm table-pin-rows">
            <thead><tr><th>{m.exec_instrument()}</th><th>{m.direction()}</th><th class="num">{m.exec_notional()} ({risk.currency})</th></tr></thead>
            <tbody>
              {#each positions as position (position.instrument + ':' + position.direction)}
                <tr>
                  <td class="whitespace-nowrap">{position.instrument}</td>
                  <td>{position.direction === 'long' ? m.long() : m.short()}</td>
                  <td class="num">
                    {#if position.notional === null}
                      <span class="badge badge-soft badge-warning badge-sm">{m.live_unknown()}</span>
                    {:else}{fmtAmount(position.notional)}{/if}
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else if positions}
        <EmptyState title={m.exec_empty()} description={m.dash_risk_positions_empty()} />
      {:else}
        <EmptyState title={m.exec_unavailable()} description={m.dash_status_unavailable_hint()} />
      {/if}
    </Panel>
  {:else if loaded}
    <EmptyState tone="error" title={m.exec_unavailable()} description={m.dash_status_unavailable_hint()} />
  {:else}
    <div class="bb-kpis" role="status" aria-label={m.loading()}>
      {#each Array(5) as _}
        <div class="bb-kpi"><span class="skeleton h-3 w-20"></span><span class="skeleton mt-1.5 h-6 w-28"></span></div>
      {/each}
    </div>
  {/if}
</div>
