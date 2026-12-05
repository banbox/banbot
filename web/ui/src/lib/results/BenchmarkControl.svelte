<script lang="ts">
  import { getApi } from '$lib/netio';
  import * as m from '$lib/paraglide/messages.js';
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

<form class="flex flex-wrap items-end gap-2" onsubmit={load}>
  <label class="fieldset">
    <span>{m.research_benchmark_symbol()}</span>
    <input class="input input-sm max-w-52" placeholder="BTC/USDT" bind:value={symbol} />
  </label>
  <button class="btn btn-sm btn-outline" disabled={loading}>{loading ? m.loading() : m.research_benchmark()}</button>
  {#if result}
    <button class="btn btn-sm btn-ghost" type="button" onclick={download}>{m.research_export_benchmark()}</button>
  {/if}
</form>
<p class="text-xs opacity-75">{m.research_benchmark_basis()}</p>
{#if error}<p class="text-sm text-error" role="alert">{error}</p>{/if}
