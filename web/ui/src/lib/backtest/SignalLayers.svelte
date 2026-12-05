<script module lang="ts">
  import { registerOverlay, type Chart, type KLineData } from 'klinecharts';

  export interface SignalChartWindow {
    chart: Chart;
    bars: KLineData[];
    symbol: string;
    timeframe: string;
    step: number;
  }

  const signalColor = '#526ed3';
  const rejectedColor = '#db5261';
  const fillColor = '#0d917a';
  const group = 'backtest_signal_events';

  registerOverlay({
    name: group,
    totalStep: 2,
    lock: true,
    createPointFigures: ({ coordinates, overlay }) => {
      const point = coordinates[0];
      if (!point) return [];
      const { kind, rejected } = overlay.extendData as { kind: 'signal' | 'fill'; rejected: number };
      const { x, y } = point;
      if (kind === 'fill') {
        return [{ type: 'rect', attrs: { x: x - 3, y: y + 4, width: 6, height: 6 }, styles: { color: fillColor }, ignoreEvent: true }];
      }
      return [{ type: 'circle', attrs: { x, y: y - 7, r: 3.5 }, styles: { color: rejected ? rejectedColor : signalColor }, ignoreEvent: true }];
    }
  });
</script>

<script lang="ts">
  import * as m from '$lib/paraglide/messages';
  import { backtestSignals } from './api';
  import { candleMarks, type SignalRecord } from './signals';

  let { taskID, window, signals = $bindable(true), fills = $bindable(true) }: {
    taskID: string;
    window: SignalChartWindow | null;
    signals?: boolean;
    fills?: boolean;
  } = $props();

  let records = $state.raw<SignalRecord[]>([]);
  let failed = $state(false);
  let loading = $state(false);

  $effect(() => {
    const task_id = taskID;
    const current = window;
    records = [];
    failed = loading = false;
    if (!current || !task_id) return;
    const { bars, step, symbol, timeframe } = current;
    const start_ms = bars[0].timestamp;
    // A decision at the last candle's close can still belong to that candle.
    const end_ms = bars[bars.length - 1].timestamp + step + 1;
    let active = true;
    loading = true;
    void load();
    return () => { active = false; };

    async function load() {
      try {
        const seen = new Set<string>();
        const result: SignalRecord[] = [];
        let cursor: string | undefined;
        do {
          const page = await backtestSignals({ task_id, symbol, timeframe, start_ms, end_ms }, cursor);
          if (!active || !page.available) return;
          result.push(...page.records);
          cursor = page.next_cursor;
          if (cursor && seen.has(cursor)) throw new Error('Repeated backtest signals cursor');
          if (cursor) seen.add(cursor);
        } while (cursor);
        records = result;
      } catch {
        if (active) failed = true;
      } finally {
        if (active) loading = false;
      }
    }
  });

  $effect(() => {
    if (!window) return;
    const { chart, bars, step } = window;
    const enabled = records.filter(row => row.kind === 'signal' ? signals : fills);
    const overlays = candleMarks(enabled, bars, step).map(mark => ({
      name: group, groupId: group,
      points: [{ timestamp: mark.timestamp, value: mark.value }], extendData: mark
    }));
    if (overlays.length) chart.createOverlay(overlays);
    return () => { chart.removeOverlay({ groupId: group }); };
  });
</script>

<div class="flex shrink-0 flex-wrap gap-x-3 gap-y-1 items-center text-sm">
  <label class="label"><input type="checkbox" class="checkbox checkbox-xs" bind:checked={signals} />
    <span class="size-2 rounded-full" style:background={signalColor} aria-hidden="true"></span>{m.bt_signals_layer()}
  </label>
  {#if signals}<span class="inline-flex items-center gap-1"><span class="size-2 rounded-full" style:background={rejectedColor} aria-hidden="true"></span>{m.bt_signal_rejected()}</span>{/if}
  <label class="label"><input type="checkbox" class="checkbox checkbox-xs" bind:checked={fills} />
    <span class="size-2" style:background={fillColor} aria-hidden="true"></span>{m.bt_simulated_fills()}
  </label>
  {#if loading}<span role="status">{m.loading()}</span>{/if}
  {#if failed}<span class="text-error" role="alert">{m.bt_signals_failed()}</span>{/if}
</div>
