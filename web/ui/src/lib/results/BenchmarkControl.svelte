<script lang="ts">
  import { getApi } from '$lib/netio';
  import * as m from '$lib/paraglide/messages.js';
  import Icon from '$lib/Icon.svelte';
  import { benchmarkCSV, type Benchmark } from './research';

  let { taskID, update }: { taskID: number | string; update: (value: Benchmark | null) => void } = $props();
  let symbol = $state('');
  let result = $state<Benchmark | null>(null);
  let error = $state('');
  let loading = $state(false);

  async function load(event: SubmitEvent) {
    event.preventDefault();
    loading = true;
    error = '';
    const response = await getApi('/dev/bt_benchmark', { task_id: taskID, symbol: symbol.trim() });
    loading = false;
    result = response.code === 200 ? response.data : null;
    error = result ? '' : response.msg || m.bt_assets_unavailable();
    update(result);
  }

  function download() {
    if (!result) return;
    const url = URL.createObjectURL(new Blob([benchmarkCSV(result)], { type: 'text/csv;charset=utf-8' }));
    const link = document.createElement('a');
    link.href = url;
    link.download = `backtest-${taskID}-buy-hold.csv`;
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 0);
  }
</script>

<div class="flex min-w-0 flex-col gap-1.5">
  <form class="flex flex-wrap items-end gap-2" onsubmit={load}>
    <label class="flex flex-col gap-1 text-sm">
      <span class="bb-muted text-xs">{m.research_benchmark_symbol()}</span>
      <input class="input input-sm w-44" placeholder={m.research_benchmark_symbol()} bind:value={symbol} />
    </label>
    <button class="btn btn-sm" disabled={loading}>
      {#if loading}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
      {m.research_benchmark()}
    </button>
    {#if result}
      <button class="btn btn-sm btn-ghost" type="button" onclick={download}>
        <Icon name="download" class="size-3.5" />{m.research_export_benchmark()}
      </button>
    {/if}
  </form>
  {#if error}<p class="text-xs text-error" role="alert">{error}</p>{/if}
  <p class="bb-subtle max-w-[80ch] text-xs">{m.research_benchmark_basis()}</p>
</div>
