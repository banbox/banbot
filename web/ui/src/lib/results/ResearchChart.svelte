<script lang="ts">
	import { onMount } from 'svelte';
	import { fmtDateStr } from '$lib/dateutil';
	import { chartPalette } from '$lib/kline/coms';
	import { displayTimezone } from '$lib/stores/timezone';
	import * as m from '$lib/paraglide/messages.js';
	import { normalizeWindow, type Line, type TimeWindow } from './research';

	let {
		lines,
		label,
		bounds,
		selection = null,
		select,
		height = 190,
		format = 'number'
	}: {
		lines: Line[];
		label: string;
		bounds: TimeWindow;
		selection?: TimeWindow | null;
		select?: (window: TimeWindow) => void;
		/** 画布高度（px），概览核心图建议 280 */
		height?: number;
		/** y 轴与读数格式：number 或 percent（数值已是百分数） */
		format?: 'number' | 'percent';
	} = $props();

	// 序列配色取自 --bb-series-N；画布无法直接使用 CSS 变量，主题切换时重新读取并重绘
	const seriesCount = 8;
	let colors = $state.raw<string[]>([]);
	onMount(() => {
		const sync = () => {
			colors = chartPalette(true).series;
		};
		sync();
		const watch = new MutationObserver(sync);
		watch.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
		return () => watch.disconnect();
	});
	let canvas = $state<HTMLCanvasElement>();
	let width = $state(0);
	let drag = $state<number | null>(null);
	let cursor = $state<number | null>(null);
	let hover = $state<number | null>(null);
	const margin = $derived(format === 'percent' ? 58 : 54);
	const right = 12;
	const top = 10;
	const bottom = 26;
	const span = $derived(bounds[1] - bounds[0]);
	const date = (time: number) => fmtDateStr(time, 'YYYY-MM-DD HH:mm', $displayTimezone);
	const compact = new Intl.NumberFormat(undefined, {
		notation: 'compact',
		maximumFractionDigits: 2
	});
	const precise = new Intl.NumberFormat(undefined, { maximumFractionDigits: 4 });
	const axisText = (value: number) =>
		format === 'percent' ? `${compact.format(value)}%` : compact.format(value);
	const readText = (value: number) =>
		format === 'percent' ? `${precise.format(value)}%` : precise.format(value);
	const xAt = (time: number) => margin + ((time - bounds[0]) / span) * (width - margin - right);
	const timeAt = (event: PointerEvent) => {
		const left = canvas?.getBoundingClientRect().left ?? 0;
		const ratio = (event.clientX - left - margin) / (width - margin - right);
		return bounds[0] + Math.max(0, Math.min(1, ratio)) * span;
	};

	// 光标处每条线最近的采样点，用于图例读数与标记
	const readout = $derived.by(() => {
		if (hover === null || drag !== null) return null;
		return lines.map((line) => {
			let best: [number, number] | null = null;
			for (const point of line.points) {
				if (point[0] < bounds[0] || point[0] > bounds[1]) continue;
				if (!best || Math.abs(point[0] - hover!) < Math.abs(best[0] - hover!))
					best = [point[0], point[1]];
			}
			return best;
		});
	});

	$effect(() => {
		const element = canvas;
		if (!element || !colors.length || width <= margin + right || span <= 0) return;
		const ctx = element.getContext('2d');
		if (!ctx) return;
		const styles0 = getComputedStyle(element);
		const dpr = window.devicePixelRatio || 1;
		element.width = Math.round(width * dpr);
		element.height = height * dpr;
		ctx.scale(dpr, dpr);
		ctx.font = `11px ${styles0.fontFamily || 'system-ui'}`;
		let low = Infinity,
			high = -Infinity;
		for (const line of lines) {
			for (const [time, value] of line.points) {
				if (time < bounds[0] || time > bounds[1]) continue;
				low = Math.min(low, value);
				high = Math.max(high, value);
			}
		}
		if (!Number.isFinite(low)) return;
		if (low === high) {
			low -= 1;
			high += 1;
		}
		const plotHeight = height - top - bottom;
		const yAt = (value: number) => top + ((high - value) / (high - low)) * plotHeight;
		const styles = getComputedStyle(element);
		const ink = styles.color;
		const accent = styles.getPropertyValue('--color-primary').trim() || ink;
		ctx.fillStyle = ink;
		ctx.strokeStyle = ink;
		ctx.lineWidth = 1;
		ctx.globalAlpha = 0.72;
		for (let i = 0; i <= 4; i++) {
			const value = high - (i / 4) * (high - low);
			const y = Math.round(yAt(value)) + 0.5;
			ctx.fillText(axisText(value), 2, y + 4);
			ctx.globalAlpha = 0.12;
			ctx.beginPath();
			ctx.moveTo(margin, y);
			ctx.lineTo(width - right, y);
			ctx.stroke();
			ctx.globalAlpha = 0.72;
		}
		ctx.fillText(date(bounds[0]), margin, height - 5);
		ctx.textAlign = 'right';
		ctx.fillText(date(bounds[1]), width - right, height - 5);
		ctx.textAlign = 'left';
		ctx.globalAlpha = 1;
		const highlighted = drag !== null && cursor !== null ? [drag, cursor] : selection;
		if (highlighted) {
			const start = xAt(Math.min(...highlighted));
			const end = xAt(Math.max(...highlighted));
			ctx.fillStyle = accent;
			ctx.globalAlpha = 0.16;
			ctx.fillRect(start, top, end - start, plotHeight);
			ctx.globalAlpha = 1;
		}
		lines.forEach((line, index) => {
			ctx.strokeStyle = colors[index % colors.length];
			ctx.lineWidth = 1.5;
			ctx.lineJoin = 'round';
			ctx.beginPath();
			let started = false;
			for (const [time, value] of line.points) {
				if (time < bounds[0] || time > bounds[1]) continue;
				if (started) ctx.lineTo(xAt(time), yAt(value));
				else ctx.moveTo(xAt(time), yAt(value));
				started = true;
			}
			ctx.stroke();
		});
		const marks = readout;
		if (marks && hover !== null) {
			const x = Math.round(xAt(hover)) + 0.5;
			ctx.strokeStyle = ink;
			ctx.lineWidth = 1;
			ctx.globalAlpha = 0.4;
			ctx.setLineDash([3, 3]);
			ctx.beginPath();
			ctx.moveTo(x, top);
			ctx.lineTo(x, top + plotHeight);
			ctx.stroke();
			ctx.setLineDash([]);
			ctx.globalAlpha = 1;
			marks.forEach((point, index) => {
				if (!point) return;
				ctx.fillStyle = colors[index % colors.length];
				ctx.beginPath();
				ctx.arc(xAt(point[0]), yAt(point[1]), 3, 0, Math.PI * 2);
				ctx.fill();
			});
		}
	});

	function finish(event: PointerEvent) {
		if (drag === null) return;
		const range = normalizeWindow(bounds, drag, timeAt(event));
		if (range) select?.(range);
		drag = cursor = null;
	}
</script>

<div class="bb-muted min-w-0" bind:clientWidth={width}>
	<canvas
		bind:this={canvas}
		class="block w-full touch-pan-y"
		style:height={`${height}px`}
		class:cursor-crosshair={select}
		role="img"
		aria-label={label}
		onpointerdown={(event) => {
			if (!select || event.button !== 0) return;
			drag = cursor = timeAt(event);
			canvas?.setPointerCapture(event.pointerId);
		}}
		onpointermove={(event) => {
			if (drag !== null) cursor = timeAt(event);
			else hover = timeAt(event);
		}}
		onpointerleave={() => (hover = null)}
		onpointerup={finish}
		onpointercancel={() => (drag = cursor = null)}
	>
		{label}
	</canvas>
</div>
<ul class="flex min-h-5 flex-wrap items-center gap-x-4 gap-y-1 text-xs">
	{#each lines as line, index (line.label)}
		{@const point = readout?.[index]}
		<li class="inline-flex min-w-0 items-center gap-1.5">
			<span
				class="inline-block h-0.5 w-4 shrink-0"
				style:background={`var(--bb-series-${(index % seriesCount) + 1})`}
			></span>
			<span class="bb-muted break-all">{line.label}</span>
			{#if point}<span class="font-medium tabular-nums">{readText(point[1])}</span>{/if}
		</li>
	{/each}
	{#if readout && hover !== null}
		<li class="bb-subtle tabular-nums">{m.bt_at_cursor()} · {date(hover)}</li>
	{:else if select && selection}
		<li class="bb-subtle tabular-nums">
			{m.time_range()} · {date(selection[0])} – {date(selection[1])}
		</li>
	{/if}
</ul>
