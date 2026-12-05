<script lang="ts">
  import { page } from '$app/state';
  import { untrack } from 'svelte';
  import * as m from '$lib/paraglide/messages';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { liveActions, remoteAudit, type AuditRecord } from '$lib/dash/ops';
  import { acc } from '$lib/dash/store';
  import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
  import { diagnosticFailure, readDiagnostics } from '$lib/dash/diagnostics';
  import { filterAudit } from '$lib/dash/diagnostic-evidence';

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

<section class="min-w-0 p-4">
  <h1 class="mb-3 text-lg font-semibold">{m.live_audit()}</h1>
  <DiagnosticLinks current="audit" />
  {#if scoped}<p class="mt-2 text-xs text-base-content/70">{m.diag_audit_scope()}</p>{/if}
  {#if dropped !== undefined}
    <p class:text-warning={dropped > 0} class="mb-3 text-sm" role="status">{m.live_audit_dropped({ count: dropped })}</p>
  {/if}
  <form class="flex flex-wrap items-end gap-3" onsubmit={event => { event.preventDefault(); loadAudit(); }}>
    <label class="fieldset">
      <span class="label">{m.live_audit_source()}</span>
      <select class="select select-sm w-36" bind:value={filters.source}>
        <option value="">{m.all()}</option>
        {#each sources as source (source)}
          <option value={source}>{source}</option>
        {/each}
      </select>
    </label>
    <label class="fieldset">
      <span class="label">{m.live_audit_actor()}</span>
      <input class="input input-sm w-40" bind:value={filters.actor} />
    </label>
    <label class="fieldset">
      <span class="label">{m.actions()}</span>
      <select class="select select-sm w-44" bind:value={filters.action}>
        <option value="">{m.all()}</option>
        {#each actions as action (action)}
          <option value={action}>{action}</option>
        {/each}
      </select>
    </label>
    <button type="submit" class="btn btn-sm btn-primary" disabled={loading}>{m.refresh()}</button>
  </form>
  {#if error}
    <div class="mt-4"><DiagnosticError state={error} /></div>
  {:else if loading}
    <p class="mt-4 text-sm" role="status">{m.live_loading_audit()}</p>
  {:else if !visibleRecords.length}
    <p class="mt-4 text-sm">{m.no_data()}</p>
  {:else}
    <div class="mt-4 overflow-x-auto">
      <table class="table table-sm">
        <thead>
          <tr>
            <th>{m.time()} ({$displayTimezone})</th><th>{m.live_audit_source()}</th><th>{m.live_audit_actor()}</th>
            <th>{m.actions()}</th><th>{m.status()}</th><th>{m.live_audit_target()}</th>
          </tr>
        </thead>
        <tbody>
          {#each visibleRecords as record}
            <tr>
              <td class="whitespace-nowrap">{fmtDateStrTZ(record.time_ms, undefined, $displayTimezone)}</td>
              <td>{record.source}</td><td class="break-all">{record.actor}</td><td>{record.action}</td><td>{record.status}</td>
              <td class="break-all font-mono">
                {#if record.job}
                  <div>{record.job.pair} · {record.job.tf} · {record.job.strategy}</div>
                {/if}
                {#if record.order_id}
                  <div>#{record.order_id}</div>
                  <DiagnosticLinks current="audit" compact targets={['order']}
                    selection={{ order_id: String(record.order_id) }} />
                {/if}
                {#if record.parameters?.length}<div>{record.parameters.join(', ')}</div>{/if}
                {#if record.side}<div>{record.side} · {record.cost ?? '–'}</div>{/if}
                {#if record.until_ms}<div>{fmtDateStrTZ(record.until_ms, undefined, $displayTimezone)}</div>{/if}
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  {/if}
</section>
