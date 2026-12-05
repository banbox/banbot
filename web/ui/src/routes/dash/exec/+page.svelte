<script lang="ts">
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { fmtDateStr } from '$lib/dateutil';
  import * as m from '$lib/paraglide/messages';
  import { watchDashboard, type ExecutionStatus } from '$lib/dash/events';
  import { acc } from '$lib/dash/store';
  import { describeLifecycleRun, type LifecycleScope, type LifecycleRun } from '$lib/dash/lifecycle';
  import { getAccApi } from '$lib/netio';
  import { displayTimezone } from '$lib/stores/timezone';
  import { site } from '$lib/stores/site';
  import FactorPositions from '$lib/dash/FactorPositions.svelte';
  import { readBotVersion } from './bot-version';

  type EvidenceState = 'ready' | 'missing' | 'disabled' | 'offline';
  type ShutdownEvidence = { state: EvidenceState; runs?: LifecycleScope };
  type HubDiagnostics = {
    account: string;
    ledger: EvidenceState;
    backlog: { in_flight: number; uncertain: number; unassigned_positions: number } | null;
    account_status: EvidenceState;
    robot: ShutdownEvidence;
    owner: ShutdownEvidence;
  };
  type ExecutionDetails = ExecutionStatus & {
    diagnostics?: HubDiagnostics;
    last_reconciliation?: { updated_ms: number } | null;
    last_loss_stop?: {
      tripped_at_ms: number;
      paused_until_ms: number;
      window_ms: number;
      loss_rate: string;
    } | null;
  };

  let result = $state.raw<{
    scope: { url: string; account: string; token: string };
    availability: 'ready' | 'missing' | 'offline' | 'forbidden';
    status: ExecutionDetails | null;
  } | null>(null);
  const current = $derived($site.apiReady &&
    result?.scope.url === $acc.url && result.scope.account === $acc.account && result.scope.token === $acc.token ?
    result : null);
  const status = $derived(current?.status ?? null);
  const nodeHost = $derived(displayHost($acc.url));
  const versionScope = $derived($site.apiReady && $acc.account && $acc.token
    ? JSON.stringify([$acc.url, $acc.account, $acc.token])
    : undefined);
  let versionResult = $state<{ scope: string; version: string | null }>();
  const version = $derived(versionResult && versionResult.scope === versionScope ? versionResult.version : undefined);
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
  const evidence = {
    ready: m.u6_hub_ready,
    missing: m.u6_hub_missing,
    disabled: m.u6_hub_disabled,
    offline: m.u6_hub_offline,
    forbidden: m.u6_hub_forbidden,
  };
  const lifecycleKinds = {
    startup: m.lifecycle_startup,
    disconnect: m.lifecycle_disconnect,
    recovery: m.lifecycle_recovery,
    error: m.live_error,
    stop_requested: m.lifecycle_stop_requested,
    cancel_orders: m.lifecycle_cancel_orders,
    order_finality: m.lifecycle_order_finality,
    positions: m.lifecycle_positions,
    stopped: m.lifecycle_stopped,
  };
  const lifecycleResults = {
    started: m.lifecycle_started,
    ok: m.lifecycle_ok,
    failed: m.lifecycle_failed,
    not_performed: m.lifecycle_not_performed,
    unconfirmed: m.lifecycle_unconfirmed,
    interrupted: m.lifecycle_interrupted,
  };

  function displayHost(value: string) {
    try {
      return new URL(value).host;
    } catch {
      return '';
    }
  }

  $effect(() => {
    const scope = versionScope;
    versionResult = undefined;
    if (!scope) return;
    const controller = new AbortController();
    void readBotVersion(getAccApi, controller.signal, version => {
      versionResult = { scope, version };
    });
    return () => controller.abort();
  });

  onMount(() => watchDashboard(['execution', 'lifecycle'], async (_, isCurrent) => {
    if (!isCurrent()) return;
    const { url, account, token } = get(acc);
    const response = await getAccApi('/exec_status?factor_targets=1&diagnostics=1');
    if (!isCurrent()) return;
    const scope = { url, account, token };
    const next = response as unknown as ExecutionDetails;
    if (response.code === 200 && next.health && (!next.diagnostics || next.diagnostics.account === account)) {
      result = { scope, availability: 'ready', status: next };
    } else if (response.code === 401 || response.code === 403) {
      result = { scope, availability: 'forbidden', status: null };
    } else if ([502, 503, 504].includes(response.code) ||
      (response.code === 400 && response.msg?.startsWith('FetchError'))) {
      result = { scope, availability: 'offline', status: null };
    } else {
      result = { scope, availability: 'missing', status: null };
    }
  }));
</script>

{#snippet lifecycleRun(title: string, run: LifecycleRun | null, previous: boolean)}
  <div class="min-w-0 space-y-1.5">
    <h4 class="text-xs font-semibold">{title}</h4>
    {#if run}
      {@const timeline = describeLifecycleRun(run, previous)}
      <dl class="grid grid-cols-[auto_minmax(0,1fr)] gap-x-2 text-xs">
        <dt>{m.start_time()}</dt><dd>{date(run.started_ms)}</dd>
        <dt>{m.lifecycle_stop_time()}</dt>
        <dd class:text-warning={timeline.status === 'interrupted'}>
          {timeline.status === 'interrupted' ? m.lifecycle_interrupted() : date(run.stopped_ms)}
        </dd>
      </dl>
      {#if timeline.events.length}
        <ol class="max-h-56 divide-y divide-base-200 overflow-y-auto border-s border-base-200 ps-2">
          {#each timeline.events as event}
            {@const kind = Object.hasOwn(lifecycleKinds, event.kind) ? lifecycleKinds[event.kind] : m.live_unknown}
            {@const outcome = Object.hasOwn(lifecycleResults, event.result) ? lifecycleResults[event.result] : m.live_unknown}
            <li class="flex flex-wrap justify-between gap-x-2 py-1 text-xs">
              <span>{kind()} · {outcome()}</span>
              <span class="tabular-nums text-base-content/65">{date(event.at_ms)}</span>
            </li>
          {/each}
        </ol>
      {:else}
        <p class="text-xs text-base-content/65">{m.lifecycle_no_events()}</p>
      {/if}
    {:else}
      <p class="text-xs text-base-content/65">{m.lifecycle_no_run()}</p>
    {/if}
  </div>
{/snippet}

{#snippet shutdownScope(title: string, value: ShutdownEvidence)}
  <section class="space-y-2 border-t border-base-200 pt-2">
    <h3 class="text-sm font-medium">{title}</h3>
    {#if value.runs}
      <div class="grid gap-3 sm:grid-cols-2">
        {@render lifecycleRun(m.lifecycle_current_run(), value.runs.current, false)}
        {@render lifecycleRun(m.lifecycle_previous_run(), value.runs.previous, true)}
      </div>
    {:else}
      <p class="text-sm text-base-content/65">{evidence[value.state]()}</p>
    {/if}
  </section>
{/snippet}

<div class="space-y-6 p-4">
  <h1 class="text-xl font-semibold">{m.exec_title()}</h1>
  <DiagnosticLinks current="exec" />
  {#if $acc.account}
    <dl class="grid gap-x-4 gap-y-2 text-sm sm:grid-cols-2">
      <div class="min-w-0">
        <dt class="text-base-content/65">{m.u6_hub_node()}</dt>
        <dd class="break-all font-medium">{$acc.name || nodeHost || '—'}{#if $acc.name && nodeHost && $acc.name !== nodeHost} · {nodeHost}{/if}</dd>
      </div>
      <div class="min-w-0">
        <dt class="text-base-content/65">{m.u6_hub_account()}</dt>
        <dd class="break-all font-medium">{$acc.account}</dd>
      </div>
      {#if $acc.token}
        <div class="min-w-0">
          <dt class="text-base-content/65">{m.version()}</dt>
          <dd class="wrap-anywhere font-medium" aria-live="polite">
            {version === undefined ? m.loading() : version ?? m.live_unknown()}
          </dd>
        </div>
      {/if}
    </dl>
  {/if}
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
    <section class="space-y-2">
      <h2 class="text-base font-semibold">{m.u6_hub_title()}</h2>
      {#if status.diagnostics}
        {@const diagnostic = status.diagnostics}
        <p class="text-sm text-base-content/65">{m.u6_hub_ledger()} · {evidence[diagnostic.ledger]()}</p>
        {#if diagnostic.backlog}
          <dl class="grid grid-cols-2 gap-3 text-sm lg:grid-cols-3">
            <div>
              <dt class="text-base-content/65">{m.exec_pending_orders()}</dt>
              <dd class="font-medium tabular-nums">{diagnostic.backlog.in_flight}</dd>
            </div>
            <div>
              <dt class="text-base-content/65">{m.u6_hub_uncertain_orders()}</dt>
              <dd class="font-medium tabular-nums" class:text-warning={diagnostic.backlog.uncertain > 0}>{diagnostic.backlog.uncertain}</dd>
            </div>
            <div>
              <dt class="text-base-content/65">{m.u6_hub_unassigned_positions()}</dt>
              <dd class="font-medium tabular-nums" class:text-warning={diagnostic.backlog.unassigned_positions > 0}>{diagnostic.backlog.unassigned_positions}</dd>
            </div>
          </dl>
          {#if status.risk_frozen || status.health.reconciliation.state === 'stalled'}
            <p class="text-sm text-base-content/65">{m.u6_hub_mismatch_cause_missing()}</p>
          {/if}
        {/if}
      {:else}
        <p class="text-sm text-base-content/65">{m.u6_hub_missing()}</p>
      {/if}
    </section>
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
          <p class="text-sm text-base-content/65">
            {status.diagnostics && status.diagnostics.account_status !== 'ready'
              ? evidence[status.diagnostics.account_status]()
              : m.exec_loss_stop_unavailable()}
          </p>
        {/if}
      </section>
    {/if}
    <section class="space-y-2">
      <h2 class="text-base font-semibold">{m.lifecycle_title()}</h2>
      {#if status.diagnostics}
        {@render shutdownScope(m.lifecycle_robot(), status.diagnostics.robot)}
        {#if status.mode === 'hub'}
          {@render shutdownScope(m.lifecycle_owner(), status.diagnostics.owner)}
        {/if}
      {:else}
        <p class="text-sm text-base-content/65">{m.u6_hub_missing()}</p>
      {/if}
    </section>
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
    <p class="text-sm text-base-content/65" role="status">
      {current ? evidence[current.availability]() : !$acc.account ? m.u6_hub_no_account() :
        !$acc.token ? m.u6_hub_forbidden() : m.loading()}
    </p>
  {/if}
</div>
