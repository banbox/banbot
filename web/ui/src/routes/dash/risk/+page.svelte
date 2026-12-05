<script lang="ts">
  import { onMount } from 'svelte';
  import * as m from '$lib/paraglide/messages';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { getRiskSummary, watchDashboard, type RiskSummary } from '$lib/dash/events';

  let risk = $state<RiskSummary | null>(null);
  let loaded = $state(false);
  const percent = (value: number | null) => value === null ? '—' : value.toLocaleString(undefined, {style: 'percent', maximumFractionDigits: 2});

  onMount(() => watchDashboard(['balance'], async (_, isCurrent) => {
    if (!isCurrent()) return;
    const next = await getRiskSummary();
    if (isCurrent()) {
      risk = next;
      loaded = true;
    }
  }));
</script>

<div class="space-y-6 p-4">
  <h1 class="text-xl font-semibold">{m.exec_risk_title()}</h1>
  {#if risk}
    <dl class="grid grid-cols-2 gap-x-4 gap-y-3 border-y border-base-200 py-4 text-sm lg:grid-cols-3">
      {#each [
        [m.exec_gross_exposure(), risk.gross_exposure === null ? '—' : risk.gross_exposure + ' ' + risk.currency],
        [m.exec_margin_used(), risk.margin_used === null ? '—' : risk.margin_used.toLocaleString(undefined, {maximumFractionDigits: 8}) + ' ' + risk.currency],
        [m.exec_daily_drawdown(), percent(risk.daily_drawdown)],
        [m.exec_account_drawdown(), percent(risk.account_drawdown)],
        [m.entry_status(), risk.entry_enabled === null ? m.live_unknown() : risk.entry_enabled ? m.allow_entry() : m.exec_entry_paused()]
      ] as [label, value] (label)}
        <div>
          <dt class="text-base-content/65">{label}</dt>
          <dd class="mt-0.5 break-words font-medium tabular-nums">{value}</dd>
        </div>
      {/each}
      {#if risk.entry_until_ms > Date.now()}
        <div>
          <dt class="text-base-content/65">{m.exec_entry_until()}</dt>
          <dd>{fmtDateStrTZ(risk.entry_until_ms, 'YYYY-MM-DD HH:mm:ssZZ', $displayTimezone)}</dd>
        </div>
      {/if}
    </dl>
    <section class="space-y-2">
      <h2 class="text-base font-semibold">{m.exec_exposure_by_instrument()}</h2>
      {#if risk.positions?.length}
        <div class="overflow-x-auto">
          <table class="table table-zebra table-sm">
            <thead><tr><th>{m.exec_instrument()}</th><th>{m.direction()}</th><th>{m.exec_notional()}</th></tr></thead>
            <tbody>
              {#each risk.positions as position (position.instrument + ':' + position.direction)}
                <tr>
                  <td>{position.instrument}</td><td>{position.direction === 'long' ? m.long() : m.short()}</td>
                  <td>{position.notional === null ? '—' : position.notional + ' ' + risk.currency}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else}
        <p class="text-sm text-base-content/65">{risk.positions ? m.exec_empty() : m.exec_unavailable()}</p>
      {/if}
    </section>
  {:else}
    <p class="text-sm text-base-content/65">{loaded ? m.exec_unavailable() : m.loading()}</p>
  {/if}
</div>
