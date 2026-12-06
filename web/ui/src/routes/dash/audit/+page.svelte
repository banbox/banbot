<script lang="ts">
  import { page } from '$app/state';
  import { untrack } from 'svelte';
  import * as m from '$lib/paraglide/messages';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtTime } from '$lib/dateutil';
  import { liveActions, remoteAudit, type AuditRecord } from '$lib/dash/ops';
  import { acc } from '$lib/dash/store';
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
  import { diagnosticFailure, readDiagnostics } from '$lib/dash/diagnostics';
  import { filterAudit } from '$lib/dash/diagnostic-evidence';
  import { localizeHref } from '$lib/paraglide/runtime';
  import Icon from '$lib/Icon.svelte';
  import { PageHeader, Panel, EmptyState } from '$lib/ui';

  const sources = ['web', 'telegram', 'cli', 'mcp'];
  const actions = ['close_order', 'trading_switch', ...liveActions];
  let filters = $state({ source: '', actor: '', action: '' });
  let records = $state<AuditRecord[]>([]);
  let dropped = $state<number>();
  let loading = $state(true);
  let error = $state<ReturnType<typeof diagnosticFailure>>();
  let request = 0;
  const linked = $derived(readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams()));
  const scoped = $derived(Boolean(linked.order_id || linked.pair || linked.strategy || linked.tf || linked.start_ms || linked.end_ms));
  const visibleRecords = $derived(filterAudit(records, linked));

  // 展开的记录，按对象引用记录；重新加载后自动收起
  let expanded = $state.raw(new Set<AuditRecord>());
  const filtered = $derived(Boolean(filters.source || filters.actor.trim() || filters.action));

  function toggle(record: AuditRecord) {
    const next = new Set(expanded);
    if (!next.delete(record)) next.add(record);
    expanded = next;
  }

  function statusTone(status: string) {
    if (/fail|error|denied|reject|forbid/i.test(status)) return 'badge-error';
    if (/partial|unknown|pending|uncertain|timeout/i.test(status)) return 'badge-warning';
    if (/^(ok|success|succeeded|done|submitted)$/i.test(status)) return 'badge-success';
    return '';
  }

  function hasDetail(record: AuditRecord) {
    return Boolean(record.job || record.order_id || record.parameters?.length || record.side ||
      record.until_ms || record.enabled !== undefined);
  }

  async function loadAudit() {
    loading = true;
    error = undefined;
    const account = $acc;
    const version = ++request;
    const rsp = await remoteAudit({ ...filters, actor: filters.actor.trim(), limit: scoped ? 200 : 100 });
    if (account !== $acc || version !== request) return;
    records = rsp.code === 200 && Array.isArray(rsp.records) ? rsp.records : [];
    dropped = rsp.code === 200 && typeof rsp.dropped === 'number' ? rsp.dropped : undefined;
    if (rsp.code !== 200) error = diagnosticFailure(rsp.code, rsp.msg);
    loading = false;
  }

  $effect(() => {
    void linked;
    if (!$acc.token) return;
    untrack(() => { void loadAudit(); });
    return () => { request++; };
  });
</script>

<div class="bb-page">
  <PageHeader title={m.live_audit()} description={scoped ? m.diag_audit_scope() : undefined}>
    {#snippet meta()}
      {#if dropped !== undefined}
        <span class="badge badge-soft badge-sm h-auto {dropped > 0 ? 'badge-warning' : ''}" role="status">{m.live_audit_dropped({ count: dropped })}</span>
      {/if}
    {/snippet}
    {#snippet actions()}
      <a class="btn btn-sm btn-ghost" href={localizeHref('/dash/approvals')}>{m.approvals_title()}</a>
      <a class="btn btn-sm btn-ghost" href={localizeHref('/dash/inspect')}>{m.inspect_title()}</a>
      <button type="button" class="btn btn-sm" onclick={loadAudit} disabled={loading || !$acc.token}>
        {#if loading && $acc.token}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{:else}<Icon name="refresh" class="size-4" />{/if}
        {m.refresh()}
      </button>
    {/snippet}
    <DiagnosticLinks current="audit" />
  </PageHeader>

  <form class="bb-toolbar" onsubmit={event => { event.preventDefault(); loadAudit(); }}>
    <label class="flex items-center gap-1.5 text-xs">
      <span class="bb-muted">{m.live_audit_source()}</span>
      <select class="select select-sm w-28" bind:value={filters.source}
        onchange={(event) => { filters.source = event.currentTarget.value; loadAudit(); }}>
        <option value="">{m.all()}</option>
        {#each sources as source (source)}
          <option value={source}>{source}</option>
        {/each}
      </select>
    </label>
    <label class="flex items-center gap-1.5 text-xs">
      <span class="bb-muted">{m.actions()}</span>
      <select class="select select-sm w-40" bind:value={filters.action}
        onchange={(event) => { filters.action = event.currentTarget.value; loadAudit(); }}>
        <option value="">{m.all()}</option>
        {#each actions as action (action)}
          <option value={action}>{action}</option>
        {/each}
      </select>
    </label>
    <label class="flex items-center gap-1.5 text-xs">
      <span class="bb-muted">{m.live_audit_actor()}</span>
      <input class="input input-sm w-36" type="search" bind:value={filters.actor}
        onchange={(event) => { filters.actor = event.currentTarget.value; loadAudit(); }} />
    </label>
  </form>

  <Panel flush>
    {#if !$acc.token}
      <EmptyState icon="clipboard-check" title={m.u6_hub_no_account()}>
        <a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
      </EmptyState>
    {:else if error}
      <div class="p-4"><DiagnosticError state={error} /></div>
    {:else if loading}
      <p class="flex items-center gap-2 p-4 text-[0.8125rem] bb-muted" role="status">
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.live_loading_audit()}
      </p>
    {:else if !visibleRecords.length}
      <EmptyState icon="clipboard-check" title={m.no_data()}
        description={filtered || scoped ? m.dash_audit_no_match_desc() : m.dash_audit_empty_desc()} />
    {:else}
      <div class="bb-scroll-x max-h-[calc(100dvh-var(--bb-topbar-h)-13rem)] min-h-64 overflow-auto">
        <table class="table table-sm table-pin-rows">
          <thead>
            <tr>
              <th class="w-0"><span class="sr-only">{m.details()}</span></th>
              <th>{m.time()} ({$displayTimezone})</th><th>{m.live_audit_source()}</th><th>{m.live_audit_actor()}</th>
              <th>{m.actions()}</th><th>{m.status()}</th><th>{m.live_audit_target()}</th>
            </tr>
          </thead>
          <tbody>
            {#each visibleRecords as record}
              {@const open = expanded.has(record)}
              {@const detail = hasDetail(record)}
              <!-- svelte-ignore a11y_click_events_have_key_events -->
              <tr class={detail ? 'cursor-pointer' : ''} onclick={detail ? () => toggle(record) : undefined}>
                <td class="pr-0">
                  {#if detail}
                    <button type="button" class="btn btn-ghost btn-xs btn-square" aria-expanded={open}
                      aria-label={open ? m.dash_hide_details() : m.dash_show_details()}
                      onclick={(event) => { event.stopPropagation(); toggle(record); }}>
                      <Icon name={open ? 'chevron-down' : 'chevron-right'} class="size-3.5" />
                    </button>
                  {/if}
                </td>
                <td class="whitespace-nowrap">{fmtTime(record.time_ms, $displayTimezone)}</td>
                <td><span class="badge badge-soft badge-sm whitespace-nowrap">{record.source}</span></td>
                <td class="max-w-48 wrap-anywhere">{record.actor}</td>
                <td class="whitespace-nowrap">{record.action}</td>
                <td><span class="badge badge-soft badge-sm h-auto max-w-48 wrap-anywhere {statusTone(record.status)}">{record.status}</span></td>
                <td class="max-w-80 wrap-anywhere">
                  {#if record.job}{record.job.pair} · {record.job.tf} · {record.job.strategy}{/if}
                  {#if record.order_id}<span class="whitespace-nowrap">{record.job ? ' · ' : ''}#{record.order_id}</span>{/if}
                  {#if !record.job && !record.order_id}
                    {#if record.parameters?.length}{record.parameters.join(', ')}
                    {:else if record.until_ms}{fmtTime(record.until_ms, $displayTimezone)}
                    {:else}<span class="bb-subtle">-</span>{/if}
                  {/if}
                </td>
              </tr>
              {#if open}
                <tr class="bg-base-200">
                  <td></td>
                  <td colspan="6" class="py-3">
                    <dl class="bb-dl max-w-3xl">
                      {#if record.job}
                        <dt>{m.pair()}</dt><dd>{record.job.pair}</dd>
                        <dt>{m.timeframe()}</dt><dd>{record.job.tf}</dd>
                        <dt>{m.strategy()}</dt><dd>{record.job.strategy}</dd>
                      {/if}
                      {#if record.order_id}
                        <dt>{m.order_id()}</dt>
                        <dd class="flex flex-wrap items-center gap-x-3 gap-y-1">
                          <span>#{record.order_id}</span>
                          <DiagnosticLinks current="audit" compact targets={['order']}
                            selection={{ order_id: String(record.order_id) }} />
                        </dd>
                      {/if}
                      {#if record.parameters?.length}
                        <dt>{m.live_job_parameters()}</dt><dd class="font-mono text-xs">{record.parameters.join(', ')}</dd>
                      {/if}
                      {#if record.enabled !== undefined}
                        <dt>{m.status()}</dt><dd>{record.enabled ? m.u6_settings_enabled() : m.u6_settings_disabled()}</dd>
                      {/if}
                      {#if record.side}
                        <dt>{m.side()}</dt><dd>{record.side}</dd>
                        <dt>{m.cost()}</dt><dd>{record.cost ?? '-'}</dd>
                      {/if}
                      {#if record.until_ms}
                        <dt>{m.exec_entry_until()}</dt><dd>{fmtTime(record.until_ms, $displayTimezone)}</dd>
                      {/if}
                    </dl>
                  </td>
                </tr>
              {/if}
            {/each}
          </tbody>
        </table>
      </div>
    {/if}
  </Panel>
</div>
