<script lang="ts">
  import * as m from '$lib/paraglide/messages.js';
  import Icon from '$lib/Icon.svelte';
  import { serializeReport, type ExportFormat, type ExportRow } from './report-download';

  let { filename, label = m.research_export_metrics(), rows, load }: {
    filename: string;
    label?: string;
    rows?: ExportRow[];
    load?: () => Promise<ExportRow[]>;
  } = $props();
  let busy = $state(false);
  let status = $state('');
  let failed = $state(false);

  async function download(format: ExportFormat) {
    if (busy) return;
    busy = true;
    failed = false;
    status = '';
    try {
      const data = load ? await load() : rows ?? [];
      if (!data.length) {
        status = m.research_export_empty();
        return;
      }
      const type = format === 'csv' ? 'text/csv;charset=utf-8' : 'application/json';
      const url = URL.createObjectURL(new Blob([serializeReport(data, format)], { type }));
      const link = document.createElement('a');
      link.href = url;
      link.download = `${filename}.${format}`;
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 0);
    } catch (error) {
      failed = true;
      status = error instanceof Error ? error.message : m.bt_request_failed();
    } finally {
      busy = false;
    }
  }
</script>

<div class="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1 text-xs" role="group" aria-label={label}>
  <span class="bb-muted inline-flex items-center gap-1"><Icon name="download" class="size-3.5" />{label}</span>
  <span class="join">
    {#each ['csv', 'json'] as const as format}
      <button class="btn btn-xs join-item" type="button" disabled={busy}
        aria-label={`${label} · ${format.toUpperCase()}`} onclick={() => download(format)}>{format.toUpperCase()}</button>
    {/each}
  </span>
  {#if busy}<span class="loading loading-spinner loading-xs" role="status" aria-label={m.loading()}></span>{/if}
  {#if status}<span role={failed ? 'alert' : 'status'} class={failed ? 'text-error' : 'bb-muted'}>{status}</span>{/if}
</div>
