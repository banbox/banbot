<script lang="ts">
	/**
	 * 指标卡，放在 .bb-kpis 网格里。
	 *   <Kpi label="总收益" value={fmtMoney(v)} trend={v} />                 trend 仅用于涨跌着色
	 *   <Kpi label="最大回撤" value="12.3%" tone="danger" hint="峰谷最大跌幅" />  tone 用于风险/状态着色
	 *   <Kpi label="Sharpe" value={2.1} sub="年化" delta={{ value: '+0.3', trend: 1 }} />
	 *   <Kpi label="策略" value={name} compact mono href="/dash/strat_job" />    整卡可点
	 *   <Kpi label="余额" loading />                                            骨架
	 * 值与副标题默认单行省略并自动补 title；长文本无需自己截断。
	 */
	import type { Snippet } from 'svelte';
	import Tip from './Tip.svelte';

	interface Props {
		label: string;
		value?: string | number | null;
		/** 紧跟数值的单位，小号灰字 */
		unit?: string;
		sub?: string;
		/** 指标口径说明，在标签后显示 info 提示；href 形态下并入整卡 title */
		hint?: string;
		/** 数值的涨跌着色：正为涨、负为跌；不传则中性 */
		trend?: number | null;
		/** 风险/状态着色：ok 绿、warn 琥珀、danger 红；不走涨跌色 */
		tone?: 'neutral' | 'ok' | 'warn' | 'danger';
		/** 与对比值的差异，trend 决定涨跌色 */
		delta?: { value: string; trend: number };
		/** 给定后整卡是链接 */
		href?: string;
		/** symbol/ID 等：等宽字体 */
		mono?: boolean;
		/** 文本或时间戳类的值（周期列表、时间、时长、状态词）：用小号半粗体，不放大 */
		compact?: boolean;
		loading?: boolean;
		children?: Snippet;
	}
	let {
		label,
		value,
		unit,
		sub,
		hint,
		trend,
		tone = 'neutral',
		delta,
		href,
		mono = false,
		compact = false,
		loading = false,
		children
	}: Props = $props();

	// 数值变化时闪一次；首次渲染与从空值载入不闪
	let node = $state<HTMLElement>();
	let previous: string | number | null | undefined;
	$effect(() => {
		const next = value;
		if (previous !== undefined && next !== undefined && next !== previous && node) {
			node.classList.remove('bb-flash');
			void node.offsetWidth;
			node.classList.add('bb-flash');
		}
		previous = next;
	});
	const text = $derived(
		value === null || value === undefined || value === '' ? '-' : String(value)
	);
</script>

<svelte:element
	this={href ? 'a' : 'div'}
	class="bb-kpi"
	class:is-ok={tone === 'ok'}
	class:is-warn={tone === 'warn'}
	class:is-danger={tone === 'danger'}
	href={href || undefined}
	title={href && hint ? hint : undefined}
>
	<span class="bb-kpi-label">
		<span class="bb-kpi-label-text" title={label}>{label}</span>
		{#if hint && !href}<Tip text={hint} />{/if}
	</span>
	{#if loading}
		<span class="bb-skel" style="width:60%;height:1.25rem;margin-block:0.125rem"></span>
	{:else}
		<span
			class="bb-kpi-value"
			bind:this={node}
			class:is-compact={compact}
			class:is-mono={mono}
			class:up={!!trend && trend > 0}
			class:down={!!trend && trend < 0}
			title={children ? undefined : text}
		>
			{#if children}{@render children()}{:else}{text}{#if unit && text !== '-'}<span
						class="bb-kpi-unit">{unit}</span
					>{/if}{/if}
		</span>
	{/if}
	{#if sub || delta}
		<span class="bb-kpi-sub" title={sub}>
			{#if delta}<span
					class="num"
					class:mr-1={!!sub}
					class:up={delta.trend > 0}
					class:down={delta.trend < 0}>{delta.value}</span
				>{/if}{sub ?? ''}
		</span>
	{/if}
</svelte:element>
