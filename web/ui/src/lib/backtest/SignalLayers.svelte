<script module lang="ts">
	import { registerOverlay, type Chart, type KLineData } from 'klinecharts';
	import { chartPalette } from '$lib/kline/coms';

	export interface SignalChartWindow {
		chart: Chart;
		bars: KLineData[];
		symbol: string;
		timeframe: string;
		step: number;
	}

	// 图例用 CSS 变量；图上的标记在每次绘制时从 chartPalette() 取同一组令牌，主题切换后随图表重绘更新
	const signalColor = 'var(--bb-series-1)';
	const rejectedColor = 'var(--color-error)';
	const fillColor = 'var(--bb-series-3)';
	const group = 'backtest_signal_events';

	registerOverlay({
		name: group,
		totalStep: 2,
		lock: true,
		createPointFigures: ({ coordinates, overlay }) => {
			const point = coordinates[0];
			if (!point) return [];
			const { kind, rejected } = overlay.extendData as {
				kind: 'signal' | 'fill';
				rejected: number;
			};
			const { x, y } = point;
			const palette = chartPalette();
			if (kind === 'fill') {
				return [
					{
						type: 'rect',
						attrs: { x: x - 3, y: y + 4, width: 6, height: 6 },
						styles: { color: palette.series[2] },
						ignoreEvent: true
					}
				];
			}
			return [
				{
					type: 'circle',
					attrs: { x, y: y - 7, r: 3.5 },
					styles: { color: rejected ? palette.error : palette.series[0] },
					ignoreEvent: true
				}
			];
		}
	});
</script>

<script lang="ts">
	import * as m from '$lib/paraglide/messages';
	import { backtestSignals } from './api';
	import { candleMarks, type SignalRecord } from './signals';

	let {
		taskID,
		window,
		signals = $bindable(true),
		fills = $bindable(true)
	}: {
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
		return () => {
			active = false;
		};

		async function load() {
			try {
				// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch set, not reactive state
				const seen = new Set<string>();
				const result: SignalRecord[] = [];
				let cursor: string | undefined;
				do {
					const page = await backtestSignals(
						{ task_id, symbol, timeframe, start_ms, end_ms },
						cursor
					);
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
		const enabled = records.filter((row) => (row.kind === 'signal' ? signals : fills));
		const overlays = candleMarks(enabled, bars, step).map((mark) => ({
			name: group,
			groupId: group,
			points: [{ timestamp: mark.timestamp, value: mark.value }],
			extendData: mark
		}));
		if (overlays.length) chart.createOverlay(overlays);
		return () => {
			chart.removeOverlay({ groupId: group });
		};
	});
</script>

<div class="flex min-w-0 shrink-0 flex-wrap items-center gap-x-4 gap-y-1 text-xs">
	<label class="inline-flex cursor-pointer items-center gap-1.5">
		<input type="checkbox" class="checkbox checkbox-xs" bind:checked={signals} />
		<span class="size-2 rounded-full" style:background={signalColor} aria-hidden="true"
		></span>{m.bt_signals_layer()}
	</label>
	{#if signals}
		<span class="bb-muted inline-flex items-center gap-1.5">
			<span class="size-2 rounded-full" style:background={rejectedColor} aria-hidden="true"
			></span>{m.bt_signal_rejected()}
		</span>
	{/if}
	<label class="inline-flex cursor-pointer items-center gap-1.5">
		<input type="checkbox" class="checkbox checkbox-xs" bind:checked={fills} />
		<span class="size-2" style:background={fillColor} aria-hidden="true"
		></span>{m.bt_simulated_fills()}
	</label>
	{#if loading}<span
			class="loading loading-spinner loading-xs"
			role="status"
			aria-label={m.loading()}
		></span>{/if}
	{#if failed}<span class="text-error" role="alert">{m.bt_signals_failed()}</span>{/if}
</div>
