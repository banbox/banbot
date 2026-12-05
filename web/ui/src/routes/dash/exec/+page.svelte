<script lang="ts">
  import { onMount } from 'svelte';
  import { fmtDateStr } from '$lib/dateutil';
  import * as m from '$lib/paraglide/messages';
  import { getExecutionStatus, watchDashboard, type ExecutionStatus } from '$lib/dash/events';
  import { displayTimezone } from '$lib/stores/timezone';
  import FactorPositions from '$lib/dash/FactorPositions.svelte';

  type ExecutionDetails = ExecutionStatus & {
    last_reconciliation?: { updated_ms: number } | null;
    last_loss_stop?: {
      tripped_at_ms: number;
      paused_until_ms: number;
      window_ms: number;
      loss_rate: string;
    } | null;
  };

  let status = $state<ExecutionDetails | null>(null);
  let loaded = $state(false);
  const modes = {embedded: m.exec_embedded, hub: m.exec_hub, legacy: m.exec_legacy};
  const health = {normal: m.live_normal, stalled: m.live_stalled, error: m.live_error, unknown: m.live_unknown};
  const recovery = {
    active: m.exec_active,
    initializing: m.exec_initializing,
    stopped: m.stopped,
    waiting_authentication: m.exec_waiting_auth
  };
  const amount = (value: number | null) => value === null ? '—' : value.toLocaleString(undefined, {maximumFractionDigits: 8});
  const date = (value?: number) => value && value > 0 ? fmtDateStr(value, undefined, $displayTimezone) : '—';
  const seconds = new Intl.NumberFormat(undefined, {style: 'unit', unit: 'second'});
  const percent = new Intl.NumberFormat(undefined, {style: 'percent', maximumFractionDigits: 2});

  onMount(() => watchDashboard(['execution'], async (_, isCurrent) => {
    if (!isCurrent()) return;
    const next = await getExecutionStatus(true);
    if (isCurrent()) {
      status = next;
      loaded = true;
    }
  }));
</script>

<div class="space-y-6 p-4">
  <h1 class="text-xl font-semibold">{m.exec_title()}</h1>
  {#if status}
    {#if status.mode === 'hub'}
      <p class="text-sm text-base-content/70">{m.exec_hub_credentials()}</p>
    {/if}
    <dl class="grid grid-cols-2 gap-x-4 gap-y-3 border-y border-base-200 py-4 text-sm lg:grid-cols-4">
      {#each [
        [m.exec_mode(), modes[status.mode]()],
        [m.live_execution_connection(), health[status.health.connection.state]()],
        [m.live_reconciliation(), health[status.health.reconciliation.state]()],
        [m.exec_last_reconciliation(), date(status.last_reconciliation?.updated_ms)],
        [m.exec_recovery(), recovery[status.recovery as keyof typeof recovery]?.() ?? m.live_unknown()],
        [m.exec_equity(), amount(status.equity)],
        [m.exec_available(), amount(status.available)],
        [m.exec_sender_pid(), status.sender_pid ?? '—'],
        [m.exec_risk_frozen(), status.risk_frozen === null ? '—' : status.risk_frozen ? m.exec_frozen() : m.exec_clear()]
      ] as [label, value] (label)}
        <div>
          <dt class="text-base-content/65">{label}</dt>
          <dd class="mt-0.5 break-words font-medium tabular-nums">{value}</dd>
        </div>
      {/each}
      {#if status.currency}
        <div><dt class="text-base-content/65">{m.exec_currency()}</dt><dd>{status.currency}</dd></div>
      {/if}
      {#if status.environment}
        <div><dt class="text-base-content/65">{m.exec_environment()}</dt><dd>{status.environment}</dd></div>
      {/if}
    </dl>
    {#if status.factor_targets}
      <section class="space-y-2">
        <h2 class="text-base font-semibold">{m.factor_targets()}</h2>
        <p class="text-sm text-base-content/65">{m.factor_rebalance()} · {date(status.factor_targets.rebalance_ms)}</p>
        <FactorPositions positions={status.factor_targets.positions} />
      </section>
    {/if}
    {#if status.mode !== 'legacy'}
      <section class="space-y-2">
        <h2 class="text-base font-semibold">{m.exec_last_loss_stop()}</h2>
        {#if status.last_loss_stop}
          {@const trip = status.last_loss_stop}
          <dl class="grid grid-cols-2 gap-x-4 gap-y-3 text-sm lg:grid-cols-4">
            {#each [
              [m.exec_loss_stop_at(), date(trip.tripped_at_ms)],
              [m.exec_entry_until(), date(trip.paused_until_ms)],
              [m.exec_loss_stop_window(), seconds.format(trip.window_ms / 1000)],
              [m.exec_loss_stop_rate(), percent.format(Number(trip.loss_rate))]
            ] as [label, value] (label)}
              <div>
                <dt class="text-base-content/65">{label}</dt>
                <dd class="mt-0.5 break-words font-medium tabular-nums">{value}</dd>
              </div>
            {/each}
          </dl>
        {:else}
          <p class="text-sm text-base-content/65">{m.exec_loss_stop_unavailable()}</p>
        {/if}
      </section>
    {/if}
    <section class="space-y-2">
      <h2 class="text-base font-semibold">{m.exec_lots()}</h2>
      {#if status.lots?.length}
        <div class="overflow-x-auto">
          <table class="table table-zebra table-sm">
            <thead><tr><th>ID</th><th>{m.exec_strategy()}</th><th>{m.exec_instrument()}</th><th>{m.exec_steps()}</th><th>{m.exec_cost_basis()}</th></tr></thead>
            <tbody>
              {#each status.lots as lot (JSON.stringify([lot.strategy, lot.instrument, lot.id]))}
                <tr><td>{lot.id}</td><td>{lot.strategy}</td><td>{lot.instrument}</td><td>{lot.steps}</td><td>{lot.cost}</td></tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else}
        <p class="text-sm text-base-content/65">{status.lots ? m.exec_empty() : m.exec_unavailable()}</p>
      {/if}
    </section>
    <section class="space-y-2">
      <h2 class="text-base font-semibold">{m.exec_pending_orders()}</h2>
      {#if status.orders?.length}
        <div class="overflow-x-auto">
          <table class="table table-zebra table-sm">
            <thead><tr><th>ID</th><th>{m.exec_instrument()}</th><th>{m.direction()}</th><th>{m.status()}</th><th>{m.exec_filled_steps()}</th></tr></thead>
            <tbody>
              {#each status.orders as order (order.id)}
                <tr>
                  <td>{order.id}</td><td>{order.instrument}</td><td>{order.side}</td>
                  <td class:text-warning={order.uncertain}>{order.state}{order.uncertain ? ' · ' + m.exec_unconfirmed() : ''}</td>
                  <td>{order.filled} / {order.steps}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else}
        <p class="text-sm text-base-content/65">{status.orders ? m.exec_empty() : m.exec_unavailable()}</p>
      {/if}
    </section>
  {:else}
    <p class="text-sm text-base-content/65">{loaded ? m.exec_unavailable() : m.loading()}</p>
  {/if}
</div>
