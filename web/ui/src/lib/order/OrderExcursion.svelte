<script lang="ts">
  import * as m from '$lib/paraglide/messages';
  import { getApi } from '$lib/netio';
  import type { InOutOrder } from './types';

  type Excursion = { mae: number; mfe: number; bars: number };
  let { order, exchange }: { order: InOutOrder; exchange?: string } = $props();
  let excursion = $state<Excursion | null>(null);
  let loading = $state(false);

  $effect(() => {
    const { enter, exit, status, symbol, sid, timeframe, short } = order;
    excursion = null;
    loading = false;
    if (!exchange || status !== 4 || !enter?.filled || !exit?.filled || !enter.update_at || !exit.update_at ||
        !enter.average || !exit.average || !/^[1-9]\d*[smhdw]$/.test(timeframe)) return;
    let active = true;
    loading = true;
    void getApi('/kline/order_excursion', {
      sid, symbol, timeframe, short, entry_ms: enter.update_at, exit_ms: exit.update_at,
      entry_price: enter.average, exit_price: exit.average
    }).then(result => {
      if (active) excursion = result.code === 200 ? result.data : null;
    }).finally(() => {
      if (active) loading = false;
    });
    return () => { active = false; };
  });

  function percent(value: number | undefined) {
    return value === undefined ? '-' : (value * 100).toFixed(2) + '%';
  }
</script>

{#if exchange && order.status === 4}
  <dl class="mb-2 flex flex-wrap items-baseline gap-x-5 gap-y-1 text-sm" aria-busy={loading}
    title={m.order_excursion_basis()}>
    <div class="flex items-baseline gap-1.5">
      <dt class="bb-muted">{m.order_mae()}</dt><dd class="tabular-nums text-error">{percent(excursion?.mae)}</dd>
    </div>
    <div class="flex items-baseline gap-1.5">
      <dt class="bb-muted">{m.order_mfe()}</dt><dd class="tabular-nums text-success">{percent(excursion?.mfe)}</dd>
    </div>
    {#if loading}
      <span class="bb-subtle text-xs" role="status">{m.loading()}</span>
    {:else if !excursion}
      <span class="bb-subtle text-xs">{m.order_excursion_unavailable()}</span>
    {/if}
  </dl>
{/if}
