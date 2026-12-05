<script lang="ts">
  import { fmtDateStr } from '$lib/dateutil';
  import { displayTimezone } from '$lib/stores/timezone';
  import * as m from '$lib/paraglide/messages';

  interface Summary {
    drawdowns: { peak_ms: number; trough_ms: number; recovery_ms: number; depth: number }[] | null;
    holding_duration: { from_ms: number; to_ms: number; count: number }[];
  }
  let { request }: { request: () => Promise<{ code: number; data?: Summary; msg?: string }> } = $props();
  let data = $state.raw<Summary>();
  let loading = $state(false);
  let error = $state('');

  async function load() {
    loading = true;
    error = '';
    data = undefined;
    try {
      const result = await request();
      if (result.code !== 200 || !result.data) {
        error = result.msg || m.order_diagnostics_unavailable();
      } else {
        data = result.data;
      }
    } catch {
      error = m.order_diagnostics_unavailable();
    } finally {
      loading = false;
    }
  }

  function date(ms: number, tz: string) {
    return ms ? fmtDateStr(ms, 'YYYY-MM-DD HH:mm:ss', tz) : '–';
  }

  function duration(ms: number) {
    if (ms < 60_000) return `${Math.floor(ms / 1000)}s`;
    const minutes = Math.floor(ms / 60_000);
    const days = Math.floor(minutes / 1440);
    const hours = Math.floor(minutes % 1440 / 60);
    return [days && `${days}d`, hours && `${hours}h`, minutes % 60 && `${minutes % 60}m`].filter(Boolean).join(' ');
  }
</script>

<div class="my-2">
  <button class="btn btn-sm btn-outline" type="button" disabled={loading} onclick={load}>
    <span class="i-lucide-chart-no-axes-column" aria-hidden="true"></span>
    {loading ? m.loading() : m.order_diagnostics()}
  </button>
  {#if error}<p class="mt-2 text-sm text-error" role="alert">{error}</p>{/if}
  {#if data}
    <div class="mt-2 grid gap-3 lg:grid-cols-[1fr_auto]">
      <div class="overflow-x-auto">
        <h3 class="text-sm font-semibold">{m.order_drawdown_top()}</h3>
        {#if data.drawdowns?.length}
          <table class="table table-xs">
            <thead><tr><th>{m.order_drawdown_peak()}</th><th>{m.order_drawdown_trough()}</th>
              <th>{m.order_drawdown_depth()}</th><th>{m.exec_recovery()}</th><th>{m.order_recovery_duration()}</th></tr></thead>
            <tbody>
              {#each data.drawdowns as row}
                <tr>
                  <td>{date(row.peak_ms, $displayTimezone)}</td>
                  <td>{date(row.trough_ms, $displayTimezone)}</td>
                  <td class="font-mono">{row.depth.toPrecision(6)}</td>
                  <td>{date(row.recovery_ms, $displayTimezone)}</td>
                  <td>{row.recovery_ms ? duration(row.recovery_ms - row.trough_ms) : '–'}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {:else if data.drawdowns === null}
          <p class="text-xs opacity-70">{m.order_drawdown_currency_unavailable()}</p>
        {:else}
          <p class="text-xs opacity-70">–</p>
        {/if}
      </div>
      <div>
        <h3 class="text-sm font-semibold">{m.order_holding_distribution()}</h3>
        <dl class="grid grid-cols-[auto_auto] gap-x-4 text-xs tabular-nums">
          {#each data.holding_duration as row}
            <dt>{row.to_ms ? `${duration(row.from_ms)} – ${duration(row.to_ms)}` : `≥ ${duration(row.from_ms)}`}</dt>
            <dd class="text-right">{row.count}</dd>
          {/each}
        </dl>
      </div>
    </div>
  {/if}
</div>
