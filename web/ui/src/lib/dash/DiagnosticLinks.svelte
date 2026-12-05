<script lang="ts">
  import { page } from '$app/state';
  import * as m from '$lib/paraglide/messages';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { displayTimezone } from '$lib/stores/timezone';
  import { acc } from './store';
  import {
    diagnosticHref, diagnosticPages, readDiagnostics, type DiagnosticContext, type DiagnosticPage
  } from './diagnostics';

  let { current, selection, compact = false, targets = diagnosticPages }: {
    current: DiagnosticPage;
    selection?: DiagnosticContext;
    compact?: boolean;
    targets?: readonly DiagnosticPage[];
  } = $props();
  const context = $derived({ ...(typeof window !== 'undefined' ? readDiagnostics(page.url.searchParams) : {}), ...selection });
  const labels = {
    strat_job: m.strat_job, order: m.order, kline: m.kline, series: m.diag_series,
    log: m.logs, audit: m.live_audit, exec: m.exec_title
  };
</script>

{#if $acc.token}
  <nav class="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1 text-xs" aria-label={m.diag_navigation()}>
    {#each targets as target (target)}
      {#if target !== current}
        <a class="link link-primary" href={localizeHref(diagnosticHref(target, $acc, context))}>{labels[target]()}</a>
      {/if}
    {/each}
  </nav>
  {#if !compact && (context.pair || context.order_id || context.start_ms || context.end_ms)}
    <p class="mt-1 break-words text-xs text-base-content/70">
      {[context.pair, context.tf, context.strategy, context.order_id && '#' + context.order_id].filter(Boolean).join(' · ')}
      {#if context.start_ms || context.end_ms}
        {fmtDateStrTZ(context.start_ms ?? 0, undefined, $displayTimezone)} →
        {fmtDateStrTZ(context.end_ms ?? 0, undefined, $displayTimezone)}
      {/if}
    </p>
  {/if}
{/if}
