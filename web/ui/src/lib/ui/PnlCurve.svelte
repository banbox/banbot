<script lang="ts" module>
	export interface EquityPoint {
		/** 时间（毫秒） */
		t: number;
		/** 权益 */
		v: number;
		/** 累计净盈亏，仅机器人权益有 */
		pnl?: number;
		/** 当时未平仓订单数，仅机器人权益有 */
		open?: number;
	}
</script>

<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { fmtAmount, moneyDigits } from '$lib/common';
	import { fmtDateStr } from '$lib/dateutil';
	import { axisTemplate, equityChange, equityScale, type EquityKind } from '$lib/dash/pnl-curve';

	interface Props {
		points: EquityPoint[];
		kind?: EquityKind;
		height?: number;
		currency?: string;
		/** 界面时区 */
		zone: string;
	}
	let { points, kind = 'bot', height = 220, currency = '', zone }: Props = $props();

	const PAD = { top: 12, right: 12, bottom: 24, left: 64 };
	let width = $state(640);
	let hover = $state<number | null>(null);

	const moneyMax = $derived(moneyDigits(currency));
	const signed = (v: number) => (v > 0 ? '+' : '') + fmtAmount(v, moneyMax, 2);
	const tone = (v: number) => (v > 0 ? 'up' : v < 0 ? 'down' : '');
	const minuteText = (t: number) => fmtDateStr(t, 'YYYY-MM-DD HH:mm', zone);

	const scale = $derived(equityScale(points.map((p) => p.v)));
	const t0 = $derived(points[0]?.t ?? 0);
	const t1 = $derived(points[points.length - 1]?.t ?? 1);
	const plotW = $derived(Math.max(width - PAD.left - PAD.right, 1));
	const plotH = $derived(height - PAD.top - PAD.bottom);
	const x = (t: number) => PAD.left + (t1 === t0 ? plotW / 2 : ((t - t0) / (t1 - t0)) * plotW);
	const y = (v: number) => PAD.top + (1 - (v - scale.min) / (scale.max - scale.min)) * plotH;

	const linePath = $derived(
		points.map((p, i) => `${i ? 'L' : 'M'}${x(p.t).toFixed(1)} ${y(p.v).toFixed(1)}`).join(' ')
	);
	const areaPath = $derived(
		points.length
			? `${linePath} L${x(t1).toFixed(1)} ${(PAD.top + plotH).toFixed(1)} L${x(t0).toFixed(1)} ${(PAD.top + plotH).toFixed(1)} Z`
			: ''
	);
	const first = $derived(points[0]);
	const last = $derived(points[points.length - 1]);
	// 线与面积的涨跌色取区间末值相对起点
	const trend = $derived(first && last ? equityChange(first.v, last.v).trend : 'flat');
	const current = $derived(hover !== null ? points[hover] : last);
	const change = $derived(first && current ? equityChange(first.v, current.v) : null);
	const changeText = $derived(
		change
			? signed(change.delta) +
					(change.ratio === null
						? ''
						: ` (${change.ratio > 0 ? '+' : ''}${(change.ratio * 100).toFixed(2)}%)`)
			: ''
	);
	const xLabels = $derived.by(() => {
		if (!points.length) return [];
		const template = axisTemplate(t1 - t0);
		const text = (t: number) => fmtDateStr(t, template, zone);
		if (points.length < 2 || t1 === t0) return [{ t: t0, anchor: 'middle', text: text(t0) }];
		return [
			{ t: t0, anchor: 'start' },
			{ t: t0 + (t1 - t0) / 2, anchor: 'middle' },
			{ t: t1, anchor: 'end' }
		].map((label) => ({ ...label, text: text(label.t) }));
	});

	function onMove(event: PointerEvent) {
		if (!points.length) return;
		const box = (event.currentTarget as SVGElement).getBoundingClientRect();
		const px = event.clientX - box.left;
		let best = 0,
			bestDist = Infinity;
		for (let i = 0; i < points.length; i++) {
			const d = Math.abs(x(points[i].t) - px);
			if (d < bestDist) {
				best = i;
				bestDist = d;
			}
		}
		hover = best;
	}
</script>

<div class="pnl" bind:clientWidth={width}>
	{#if current}
		<dl class="pnl-readout" aria-live="off">
			<div><dt>{minuteText(current.t)}</dt></div>
			<div>
				<dt>{m.eq_equity()}</dt>
				<dd>{fmtAmount(current.v, moneyMax, 2)}{currency ? ' ' + currency : ''}</dd>
			</div>
			<div>
				<dt>{m.eq_change()}</dt>
				<dd class={change ? tone(change.delta) : ''}>{changeText}</dd>
			</div>
			{#if kind === 'bot' && current.pnl !== undefined}
				<div>
					<dt>{m.eq_pnl()}</dt>
					<dd class={tone(current.pnl)}>{signed(current.pnl)}</dd>
				</div>
			{/if}
			{#if kind === 'bot' && current.open !== undefined}
				<div>
					<dt>{m.eq_open()}</dt>
					<dd>{current.open}</dd>
				</div>
			{/if}
		</dl>
	{/if}
	<svg
		{width}
		{height}
		role="img"
		class="pnl-svg"
		aria-label={first && last
			? m.eq_aria({
					start: minuteText(t0),
					end: minuteText(t1),
					value: fmtAmount(last.v, moneyMax, 2),
					change: changeText
				})
			: m.eq_title()}
		onpointermove={onMove}
		onpointerleave={() => (hover = null)}
	>
		{#each scale.ticks as tick (tick)}
			<line x1={PAD.left} x2={width - PAD.right} y1={y(tick)} y2={y(tick)} class="grid" />
			<text x={PAD.left - 8} y={y(tick)} class="axis" text-anchor="end" dominant-baseline="middle"
				>{fmtAmount(tick, scale.decimals, scale.decimals)}</text
			>
		{/each}
		{#each xLabels as label (label.t)}
			<text x={x(label.t)} y={height - 6} class="axis" text-anchor={label.anchor}>{label.text}</text
			>
		{/each}
		{#if points.length}
			<path d={areaPath} class="area {trend}" />
			<path d={linePath} class="line {trend}" />
			{#if points.length === 1}<circle
					cx={x(points[0].t)}
					cy={y(points[0].v)}
					r="3"
					class="dot {trend}"
				/>{/if}
			{#if hover !== null}
				<line
					x1={x(points[hover].t)}
					x2={x(points[hover].t)}
					y1={PAD.top}
					y2={PAD.top + plotH}
					class="cross"
				/>
				<circle cx={x(points[hover].t)} cy={y(points[hover].v)} r="3.5" class="dot {trend}" />
			{/if}
		{/if}
	</svg>
</div>

<style>
	.pnl {
		min-width: 0;
	}
	.pnl-readout {
		display: flex;
		flex-wrap: wrap;
		gap: 0.25rem 1.25rem;
		margin-bottom: 0.5rem;
		font-size: 0.8125rem;
		font-variant-numeric: tabular-nums;
	}
	.pnl-readout > div {
		display: flex;
		gap: 0.375rem;
		align-items: baseline;
	}
	.pnl-readout dt {
		color: var(--bb-subtle);
	}
	.pnl-readout dd {
		font-weight: 600;
	}
	.pnl-svg {
		display: block;
		touch-action: pan-y;
	}
	.grid {
		stroke: var(--color-base-300);
		stroke-width: 1;
		opacity: 0.6;
	}
	.axis {
		fill: var(--bb-subtle);
		font-size: 11px;
		font-variant-numeric: tabular-nums;
	}
	.line {
		fill: none;
		stroke-width: 1.75;
		stroke-linejoin: round;
		stroke-linecap: round;
	}
	.line.up,
	.dot.up {
		stroke: var(--bb-up);
	}
	.line.flat,
	.dot.flat {
		stroke: var(--bb-subtle);
	}
	.line.down,
	.dot.down {
		stroke: var(--bb-down);
	}
	.area.up {
		fill: var(--bb-up);
	}
	.area.down {
		fill: var(--bb-down);
	}
	.area.flat {
		fill: var(--bb-subtle);
	}
	.area {
		opacity: 0.1;
		stroke: none;
	}
	.dot {
		fill: var(--color-base-100);
		stroke-width: 2;
	}
	.cross {
		stroke: var(--bb-subtle);
		stroke-width: 1;
		stroke-dasharray: 2 3;
	}
</style>
