<script lang="ts">
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { fmtTime } from '$lib/dateutil';
  import { fmtAmount } from '$lib/common';
  import * as m from '$lib/paraglide/messages';
  import { watchDashboard, type ExecutionStatus } from '$lib/dash/events';
  import { acc } from '$lib/dash/store';
  import { describeLifecycleRun, type LifecycleScope, type LifecycleRun } from '$lib/dash/lifecycle';
  import { getAccApi } from '$lib/netio';
  import { displayTimezone } from '$lib/stores/timezone';
  import { site } from '$lib/stores/site';
  import FactorPositions from '$lib/dash/FactorPositions.svelte';
  import { readBotVersion } from './bot-version';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { PageHeader, Panel, EmptyState, Kpi } from '$lib/ui';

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
  const amount = (value: number | null) => fmtAmount(value);
  const date = (value?: number) => value && value > 0 ? fmtTime(value, $displayTimezone) : '-';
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

  type Signal = keyof typeof health;
  const signalText = (state: Signal) => state === 'error' ? 'text-error' : state === 'stalled' ? 'text-warning' : '';
  const evidenceBadge = (state: EvidenceState) => state === 'ready' ? 'badge-success'
    : state === 'offline' ? 'badge-error' : state === 'missing' ? 'badge-warning' : '';
  const outcomeBadge: Record<string, string> = {
    ok: 'badge-success', failed: 'badge-error', unconfirmed: 'badge-warning', interrupted: 'badge-warning'
  };
  // 未确认的订单排在前面，其余保持后端顺序
  const orders = $derived(status?.orders ? [...status.orders].sort((a, b) => Number(b.uncertain) - Number(a.uncertain)) : null);
  const uncertainOrders = $derived(orders?.filter(order => order.uncertain).length ?? 0);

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
  <div class="min-w-0 space-y-2">
    <h4 class="text-xs font-semibold">{title}</h4>
    {#if run}
      {@const timeline = describeLifecycleRun(run, previous)}
      <dl class="bb-dl">
        <dt>{m.start_time()}</dt><dd>{date(run.started_ms)}</dd>
        <dt>{m.lifecycle_stop_time()}</dt>
        <dd>
          {#if timeline.status === 'interrupted'}
            <span class="badge badge-soft badge-warning badge-sm">{m.lifecycle_interrupted()}</span>
          {:else}{date(run.stopped_ms)}{/if}
        </dd>
      </dl>
      {#if timeline.events.length}
        <ol class="max-h-56 divide-y divide-base-300 overflow-y-auto border-y border-base-300">
          {#each timeline.events as event}
            {@const kind = Object.hasOwn(lifecycleKinds, event.kind) ? lifecycleKinds[event.kind] : m.live_unknown}
            {@const outcome = Object.hasOwn(lifecycleResults, event.result) ? lifecycleResults[event.result] : m.live_unknown}
            <li class="flex flex-wrap items-center gap-x-2 gap-y-0.5 py-1.5 text-xs">
              <span class="min-w-0 wrap-anywhere">{kind()}</span>
              <span class="badge badge-soft badge-sm whitespace-nowrap {outcomeBadge[event.result] ?? ''}">{outcome()}</span>
              <span class="ml-auto tabular-nums whitespace-nowrap bb-subtle">{date(event.at_ms)}</span>
            </li>
          {/each}
        </ol>
      {:else}
        <p class="text-xs bb-subtle">{m.lifecycle_no_events()}</p>
      {/if}
    {:else}
      <p class="text-xs bb-subtle">{m.lifecycle_no_run()}</p>
    {/if}
  </div>
{/snippet}

{#snippet shutdownScope(title: string, value: ShutdownEvidence, first: boolean)}
  <section class="space-y-3 {first ? '' : 'mt-4 border-t border-base-300 pt-4'}">
    <h3 class="text-[0.8125rem] font-semibold">{title}</h3>
    {#if value.runs}
      <div class="grid gap-x-6 gap-y-4 sm:grid-cols-2">
        {@render lifecycleRun(m.lifecycle_current_run(), value.runs.current, false)}
        {@render lifecycleRun(m.lifecycle_previous_run(), value.runs.previous, true)}
      </div>
    {:else}
      <p class="text-[0.8125rem] bb-muted">{evidence[value.state]()}</p>
    {/if}
  </section>
{/snippet}

<div class="bb-page">
  <PageHeader title={m.exec_title()} description={status?.mode === 'hub' ? m.exec_hub_credentials() : undefined}>
    {#snippet meta()}
      {#if status}
        <span class="badge badge-soft badge-sm">{modes[status.mode]()}</span>
        {#if status.environment}<span class="badge badge-soft badge-sm">{status.environment}</span>{/if}
        {#if status.risk_frozen}<span class="badge badge-soft badge-error badge-sm">{m.exec_risk_frozen()}</span>{/if}
      {/if}
    {/snippet}
    {#snippet actions()}
      <a class="btn btn-sm btn-ghost" href={localizeHref('/dash/risk')}>{m.exec_risk_title()}</a>
      <a class="btn btn-sm btn-ghost" href={localizeHref('/dash/approvals')}>{m.approvals_title()}</a>
    {/snippet}
    <DiagnosticLinks current="exec" />
  </PageHeader>

  {#if status}
    {@const connection = status.health.connection.state}
    {@const reconciliation = status.health.reconciliation.state}
    <div class="bb-kpis">
      <Kpi compact label={m.live_execution_connection()}>
        <span class={signalText(connection)}>{health[connection]()}</span>
      </Kpi>
      <Kpi compact label={m.live_reconciliation()} sub={`${m.exec_last_reconciliation()} ${date(status.last_reconciliation?.updated_ms)}`}>
        <span class={signalText(reconciliation)}>{health[reconciliation]()}</span>
      </Kpi>
      <Kpi compact label={m.exec_recovery()}>
        <span class:text-warning={status.recovery !== 'active'}>{recovery[status.recovery as keyof typeof recovery]?.() ?? m.live_unknown()}</span>
      </Kpi>
      <Kpi compact label={m.exec_risk_frozen()}>
        <span class:text-error={status.risk_frozen === true}>{status.risk_frozen === null ? '-' : status.risk_frozen ? m.exec_frozen() : m.exec_clear()}</span>
      </Kpi>
      <!-- 指标格里按两位小数整体不换行，完整精度放在 title -->
      <Kpi label={m.exec_equity()} sub={status.currency || undefined}>
        <span class="whitespace-nowrap" title={amount(status.equity)}>{fmtAmount(status.equity, 2, 2)}</span>
      </Kpi>
      <Kpi label={m.exec_available()} sub={status.currency || undefined}>
        <span class="whitespace-nowrap" title={amount(status.available)}>{fmtAmount(status.available, 2, 2)}</span>
      </Kpi>
    </div>
  {/if}

  {#if $acc.account || status}
    <div class="grid items-start gap-4 lg:grid-cols-2">
      {#if $acc.account}
        <Panel title={m.dash_exec_identity()}>
          <dl class="bb-dl">
            <dt>{m.u6_hub_node()}</dt>
            <dd>{$acc.name || nodeHost || '-'}{#if $acc.name && nodeHost && $acc.name !== nodeHost}{' '}<span class="whitespace-nowrap bb-muted">({nodeHost})</span>{/if}</dd>
            <dt>{m.u6_hub_account()}</dt>
            <dd>{$acc.account}</dd>
            {#if $acc.token}
              <dt>{m.version()}</dt>
              <dd aria-live="polite">{version === undefined ? m.loading() : version ?? m.live_unknown()}</dd>
            {/if}
            {#if status}
              <dt>{m.exec_mode()}</dt><dd>{modes[status.mode]()}</dd>
              {#if status.environment}<dt>{m.exec_environment()}</dt><dd>{status.environment}</dd>{/if}
              {#if status.currency}<dt>{m.exec_currency()}</dt><dd>{status.currency}</dd>{/if}
              <dt>{m.exec_sender_pid()}</dt><dd>{status.sender_pid ?? '-'}</dd>
            {/if}
          </dl>
        </Panel>
      {/if}
      {#if status}
        <Panel title={m.u6_hub_title()}>
          {#if status.diagnostics}
            {@const diagnostic = status.diagnostics}
            <dl class="bb-dl">
              <dt>{m.u6_hub_ledger()}</dt>
              <dd><span class="badge badge-soft badge-sm {evidenceBadge(diagnostic.ledger)}">{evidence[diagnostic.ledger]()}</span></dd>
              {#if diagnostic.backlog}
                <dt>{m.exec_pending_orders()}</dt>
                <dd>{diagnostic.backlog.in_flight}</dd>
                <dt>{m.u6_hub_uncertain_orders()}</dt>
                <dd>
                  {#if diagnostic.backlog.uncertain > 0}
                    <span class="badge badge-soft badge-warning badge-sm">{diagnostic.backlog.uncertain}</span>
                  {:else}{diagnostic.backlog.uncertain}{/if}
                </dd>
                <dt>{m.u6_hub_unassigned_positions()}</dt>
                <dd>
                  {#if diagnostic.backlog.unassigned_positions > 0}
                    <span class="badge badge-soft badge-warning badge-sm">{diagnostic.backlog.unassigned_positions}</span>
                  {:else}{diagnostic.backlog.unassigned_positions}{/if}
                </dd>
              {/if}
            </dl>
            {#if diagnostic.backlog && (status.risk_frozen || status.health.reconciliation.state === 'stalled')}
              <p class="mt-3 border-t border-base-300 pt-3 text-[0.8125rem] text-warning">{m.u6_hub_mismatch_cause_missing()}</p>
            {/if}
          {:else}
            <p class="text-[0.8125rem] bb-muted">{m.u6_hub_missing()}</p>
          {/if}
        </Panel>
      {/if}
    </div>
  {/if}

  {#if status}
    <Panel title={m.exec_pending_orders()} count={orders?.length} flush>
      {#snippet actions()}
        {#if uncertainOrders}
          <span class="badge badge-soft badge-warning badge-sm">{m.exec_unconfirmed()} {uncertainOrders}</span>
        {/if}
      {/snippet}
      {#if orders?.length}
        <div class="bb-scroll-x max-h-[60vh] overflow-auto">
          <table class="table table-sm table-pin-rows">
            <thead><tr><th>ID</th><th>{m.exec_instrument()}</th><th>{m.direction()}</th><th>{m.status()}</th><th class="num">{m.exec_filled_steps()}</th></tr></thead>
            <tbody>
              {#each orders as order (order.id)}
                <tr>
                  <td class="max-w-64 wrap-anywhere">{order.id}</td>
                  <td class="whitespace-nowrap">{order.instrument}</td>
                  <td>{order.side}</td>
                  <td>
                    <span class="flex flex-wrap items-center gap-1.5">
                      {order.state}
                      {#if order.uncertain}<span class="badge badge-soft badge-warning badge-sm whitespace-nowrap">{m.exec_unconfirmed()}</span>{/if}
                    </span>
                  </td>
                  <td class="num">{order.filled} / {order.steps}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else if orders}
        <EmptyState title={m.exec_empty()} description={m.dash_exec_orders_empty()} />
      {:else}
        <EmptyState title={m.exec_unavailable()} description={m.dash_status_unavailable_hint()} />
      {/if}
    </Panel>

    <Panel title={m.exec_lots()} count={status.lots?.length} flush>
      {#if status.lots?.length}
        <div class="bb-scroll-x max-h-[60vh] overflow-auto">
          <table class="table table-sm table-pin-rows">
            <thead><tr><th>ID</th><th>{m.exec_strategy()}</th><th>{m.exec_instrument()}</th><th class="num">{m.exec_steps()}</th><th class="num">{m.exec_cost_basis()}</th></tr></thead>
            <tbody>
              {#each status.lots as lot (JSON.stringify([lot.strategy, lot.instrument, lot.id]))}
                <tr>
                  <td class="max-w-64 wrap-anywhere">{lot.id}</td>
                  <td class="max-w-64 wrap-anywhere">{lot.strategy}</td>
                  <td class="whitespace-nowrap">{lot.instrument}</td>
                  <td class="num">{lot.steps}</td>
                  <td class="num">{fmtAmount(lot.cost, 8, 2)}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else if status.lots}
        <EmptyState title={m.exec_empty()} description={m.dash_exec_lots_empty()} />
      {:else}
        <EmptyState title={m.exec_unavailable()} description={m.dash_status_unavailable_hint()} />
      {/if}
    </Panel>

    {#if status.factor_targets}
      <Panel title={m.factor_targets()} count={status.factor_targets.positions.length}
        flush={status.factor_targets.positions.length > 0}>
        {#snippet actions()}
          <span class="text-xs bb-muted">{m.factor_rebalance()} <span class="tabular-nums">{date(status.factor_targets?.rebalance_ms)}</span></span>
        {/snippet}
        <FactorPositions positions={status.factor_targets.positions} />
      </Panel>
    {/if}

    {#if status.mode !== 'legacy'}
      <Panel title={m.exec_last_loss_stop()}>
        {#if status.last_loss_stop}
          {@const trip = status.last_loss_stop}
          <dl class="bb-dl">
            <dt>{m.exec_loss_stop_at()}</dt><dd>{date(trip.tripped_at_ms)}</dd>
            <dt>{m.exec_entry_until()}</dt><dd>{date(trip.paused_until_ms)}</dd>
            <dt>{m.exec_loss_stop_window()}</dt><dd>{seconds.format(trip.window_ms / 1000)}</dd>
            <dt>{m.exec_loss_stop_rate()}</dt><dd>{percent.format(Number(trip.loss_rate))}</dd>
          </dl>
        {:else}
          <p class="text-[0.8125rem] bb-muted">
            {status.diagnostics && status.diagnostics.account_status !== 'ready'
              ? evidence[status.diagnostics.account_status]()
              : m.exec_loss_stop_unavailable()}
          </p>
        {/if}
      </Panel>
    {/if}

    <Panel title={m.lifecycle_title()}>
      {#if status.diagnostics}
        {@render shutdownScope(m.lifecycle_robot(), status.diagnostics.robot, true)}
        {#if status.mode === 'hub'}
          {@render shutdownScope(m.lifecycle_owner(), status.diagnostics.owner, false)}
        {/if}
      {:else}
        <p class="text-[0.8125rem] bb-muted">{m.u6_hub_missing()}</p>
      {/if}
    </Panel>
  {:else if current || !$acc.account || !$acc.token}
    <EmptyState tone={current ? 'error' : 'neutral'}
      title={current ? evidence[current.availability]() : !$acc.account ? m.u6_hub_no_account() : m.u6_hub_forbidden()}
      description={current ? m.dash_status_unavailable_hint() : undefined}>
      {#if !current}<a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>{/if}
    </EmptyState>
  {:else}
    <div class="bb-kpis" role="status" aria-label={m.loading()}>
      {#each Array(6) as _}
        <div class="bb-kpi"><span class="skeleton h-3 w-20"></span><span class="skeleton mt-1.5 h-6 w-28"></span></div>
      {/each}
    </div>
  {/if}
</div>
