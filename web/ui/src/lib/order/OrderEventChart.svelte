<script lang="ts">
	import { dispose, init } from 'klinecharts';
	import type { Chart } from 'klinecharts';
	import { displayTimezone } from '$lib/stores/timezone';
	import ChartSummary from '$lib/kline/ChartSummary.svelte';
	import { makePeriod } from '$lib/kline/coms';
	import MyDatafeed from '$lib/kline/mydatafeed';
	import * as m from '$lib/paraglide/messages';
	import { eventCandleIndex } from './lifecycle';

	let {
		symbol,
		exchange,
		timeframe,
		events,
		focus
	}: {
		symbol: string;
		exchange: string;
		timeframe: string;
		events: { time: number; label: string }[];
		focus: number;
	} = $props();

	const summaryId = $props.id();
	let showTable = $state(false);
	const feed = new MyDatafeed();
	let host = $state<HTMLDivElement>();
	let chart = $state<Chart | null>(null);
	let status = $state<'loading' | 'missing' | 'ready'>('loading');

	$effect(() => {
		if (!host) return;
		const element = host;
		chart = init(element);
		// klinecharts 用 tabindex="1"，会把图表排到整页 Tab 序列最前
		for (const node of element.querySelectorAll<HTMLElement>('[tabindex]')) node.tabIndex = 0;
		const observer = new ResizeObserver(() => chart?.resize());
		observer.observe(element);
		return () => {
			observer.disconnect();
			dispose(element);
		};
	});

	$effect(() => {
		chart?.setTimezone($displayTimezone);
	});

	$effect(() => {
		if (!chart) return;
		const activeChart = chart;
		const ticker = symbol;
		const venue = exchange;
		const tf = timeframe;
		const eventTime = focus;
		const markers = events;
		let active = true;
		status = 'loading';
		activeChart.applyNewData([], false);
		activeChart.removeOverlay();
		void showCandles().catch(() => {
			if (active) status = 'missing';
		});
		return () => {
			active = false;
		};

		async function showCandles() {
			const period = makePeriod(tf);
			const periodMS = period.secs * 1000;
			if (!Number.isFinite(periodMS) || periodMS <= 0) {
				if (active) status = 'missing';
				return;
			}
			const { data } = await feed.getHistoryKLineData({
				symbol: { ticker, name: ticker, exchange: venue },
				period,
				from: Math.max(1, eventTime - periodMS * 60),
				to: eventTime + periodMS * 61
			});
			if (!active) return;
			activeChart.applyNewData(data, false);
			const focusIndex = eventCandleIndex(data, eventTime, periodMS);
			status = focusIndex === -1 ? 'missing' : 'ready';
			// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch map, not reactive state
			const byCandle = new Map<number, string[]>();
			for (const marker of markers) {
				const index = eventCandleIndex(data, marker.time, periodMS);
				if (index === -1) continue;
				const labels = byCandle.get(index) ?? [];
				labels.push(marker.label);
				byCandle.set(index, labels);
			}
			for (const [index, labels] of byCandle) {
				const { timestamp, high } = data[index];
				activeChart.createOverlay({
					name: 'simpleAnnotation',
					lock: true,
					points: [{ timestamp, value: high }],
					extendData: labels.join(' · ')
				});
			}
			if (focusIndex >= 0) activeChart.scrollToTimestamp(data[focusIndex].timestamp, 0);
		}
	});
</script>

<div class="mt-2 flex justify-end">
	<button
		type="button"
		class="btn btn-xs btn-ghost"
		disabled={status === 'loading'}
		onclick={() => (showTable = true)}>{m.a11y2_chart_table()}</button
	>
</div>
<div class="relative border border-base-300 rounded-sm">
	<div
		bind:this={host}
		class="h-64 w-full"
		role="img"
		aria-label={m.wp16_event_candles()}
		aria-describedby={summaryId}
	></div>
	{#if status !== 'ready'}
		<p class="absolute top-2 left-2 bg-base-100 px-2 py-1 text-xs" role="status">
			{status === 'loading' ? m.loading() : m.wp16_candle_missing()}
		</p>
	{/if}
</div>
<ChartSummary id={summaryId} {chart} {symbol} period={timeframe} bind:show={showTable} />
