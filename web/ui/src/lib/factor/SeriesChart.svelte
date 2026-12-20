<script lang="ts">
	import { fmtDateStr } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';

	type Line = {
		key: string;
		label: string;
		color: string;
		points: [number, number][];
		dashed?: boolean;
		thick?: boolean;
	};
	let {
		lines,
		xKind = 'time',
		yText,
		xLabel = '',
		height = 220,
		baseline,
		label
	}: {
		lines: Line[];
		xKind?: 'time' | 'number';
		yText: (value: number) => string;
		xLabel?: string;
		height?: number;
		/** Draws a reference rule at this y value (1 for a NAV, 0 for a return). */
		baseline?: number;
		label: string;
	} = $props();

	const PAD = { top: 10, right: 12, bottom: 24, left: 56 };
	let width = $state(640);
	let hover = $state<number | null>(null);

	const all = $derived(lines.flatMap((l) => l.points));
	const x0 = $derived(all.length ? Math.min(...all.map((p) => p[0])) : 0);
	const x1 = $derived(all.length ? Math.max(...all.map((p) => p[0])) : 1);
	const y = $derived.by(() => {
		const values = all.map((p) => p[1]);
		if (baseline !== undefined) values.push(baseline);
		let lo = values.length ? Math.min(...values) : 0;
		let hi = values.length ? Math.max(...values) : 1;
		if (lo === hi) {
			lo -= 1;
			hi += 1;
		}
		const pad = (hi - lo) * 0.05;
		return { lo: lo - pad, hi: hi + pad };
	});
	const plotW = $derived(Math.max(width - PAD.left - PAD.right, 1));
	const plotH = $derived(height - PAD.top - PAD.bottom);
	const sx = (v: number) => PAD.left + (x1 === x0 ? plotW / 2 : ((v - x0) / (x1 - x0)) * plotW);
	const sy = (v: number) => PAD.top + (1 - (v - y.lo) / (y.hi - y.lo)) * plotH;
	const path = (points: [number, number][]) =>
		points.map((p, i) => `${i ? 'L' : 'M'}${sx(p[0]).toFixed(1)} ${sy(p[1]).toFixed(1)}`).join(' ');
	const yTicks = $derived(Array.from({ length: 5 }, (_, i) => y.lo + ((y.hi - y.lo) * i) / 4));
	const xTicks = $derived.by(() => {
		const n = Math.max(2, Math.min(5, Math.floor(plotW / 120)));
		return Array.from({ length: n }, (_, i) => x0 + ((x1 - x0) * i) / (n - 1));
	});
	const xText = (v: number) =>
		xKind === 'time'
			? fmtDateStr(v, 'YYYY-MM-DD', $displayTimezone)
			: String(Math.round(v * 100) / 100);

	// Nearest x of any line to the pointer.
	const xs = $derived<number[]>([...new Set(all.map((p) => p[0]))].sort((a, b) => a - b));
	function move(event: PointerEvent) {
		const box = (event.currentTarget as SVGElement).getBoundingClientRect();
		const at = x0 + ((event.clientX - box.left - PAD.left) / plotW) * (x1 - x0);
		let best: number | null = null;
		for (const v of xs) if (best === null || Math.abs(v - at) < Math.abs(best - at)) best = v;
		hover = best;
	}
	const readout = (line: Line) => {
		const point = line.points.find((p) => p[0] === hover) ?? line.points.at(-1);
		return point ? yText(point[1]) : '-';
	};
</script>

<div class="min-w-0" bind:clientWidth={width}>
	<svg
		{width}
		{height}
		role="img"
		aria-label={label}
		class="block max-w-full text-base-content"
		onpointermove={move}
		onpointerleave={() => (hover = null)}
	>
		{#each yTicks as tick (tick)}
			<line
				x1={PAD.left}
				x2={width - PAD.right}
				y1={sy(tick)}
				y2={sy(tick)}
				stroke="currentColor"
				stroke-opacity="0.12"
			/>
			<text
				x={PAD.left - 6}
				y={sy(tick) + 4}
				text-anchor="end"
				font-size="11"
				fill="var(--bb-subtle)">{yText(tick)}</text
			>
		{/each}
		{#each xTicks as tick, i (i)}
			<text
				x={sx(tick)}
				y={height - 6}
				text-anchor={i === 0 ? 'start' : i === xTicks.length - 1 ? 'end' : 'middle'}
				font-size="11"
				fill="var(--bb-subtle)">{xText(tick)}</text
			>
		{/each}
		{#if baseline !== undefined}
			<line
				x1={PAD.left}
				x2={width - PAD.right}
				y1={sy(baseline)}
				y2={sy(baseline)}
				stroke="currentColor"
				stroke-opacity="0.4"
				stroke-dasharray="2 3"
			/>
		{/if}
		{#each lines as line (line.key)}
			<path
				d={path(line.points)}
				fill="none"
				stroke={line.color}
				stroke-width={line.thick ? 2 : 1.25}
				stroke-dasharray={line.dashed ? '5 3' : undefined}
				stroke-linejoin="round"
			/>
		{/each}
		{#if hover !== null}
			<line
				x1={sx(hover)}
				x2={sx(hover)}
				y1={PAD.top}
				y2={PAD.top + plotH}
				stroke="currentColor"
				stroke-opacity="0.35"
			/>
		{/if}
	</svg>
	<ul class="mt-1 flex flex-wrap gap-x-3 gap-y-1 text-xs">
		{#if hover !== null}
			<li class="bb-muted num">{xLabel}{xText(hover)}</li>
		{/if}
		{#each lines as line (line.key)}
			<li class="flex items-center gap-1">
				<svg width="14" height="8" aria-hidden="true"
					><line
						x1="0"
						x2="14"
						y1="4"
						y2="4"
						stroke={line.color}
						stroke-width={line.thick ? 2 : 1.5}
						stroke-dasharray={line.dashed ? '4 2' : undefined}
					/></svg
				>
				<span class="bb-muted">{line.label}</span>
				<span class="num">{readout(line)}</span>
			</li>
		{/each}
	</ul>
</div>
