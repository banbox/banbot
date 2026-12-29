<script lang="ts">
	/**
	 * 悬浮/聚焦提示（InfoTip）。用来承载「字段含义、口径、缩写解释」，代替常驻说明段落和原生 title。
	 *   <Tip text="夏普比率：超额收益 / 波动" />                      只有 info 图标
	 *   <Tip text="…" placement="bottom">任意触发内容</Tip>            给已有元素加提示
	 * - hover 与键盘聚焦都会显示（基于 daisyUI tooltip）；图标形态是 button，可 Tab 聚焦，aria-label 即说明文字。
	 * - 触屏上点击图标会聚焦，同样显示。
	 */
	import type { Snippet } from 'svelte';
	import Icon from '$lib/Icon.svelte';

	interface Props {
		text: string;
		placement?: 'top' | 'bottom' | 'start' | 'end';
		/** 图标名，默认 info；false 时必须提供 children */
		icon?: string | false;
		class?: string;
		/** 提供后作为触发元素；不提供则渲染 info 图标按钮 */
		children?: Snippet;
	}
	let { text, placement = 'top', icon = 'info', class: classes = '', children }: Props = $props();
	const dir = $derived(
		{ top: 'tooltip-top', bottom: 'tooltip-bottom', start: 'tooltip-left', end: 'tooltip-right' }[
			placement
		]
	);
</script>

<span class="tooltip {dir} bb-tip {classes}" data-tip={text}>
	{#if children}
		{@render children()}
	{:else if icon}
		<button type="button" class="bb-tip-btn" aria-label={text}>
			<Icon name={icon} class="size-3.5" />
		</button>
	{/if}
</span>

<style>
	.bb-tip {
		display: inline-flex;
		align-items: center;
		vertical-align: middle;
		min-width: 0;
	}
	/* 隐藏的气泡只是透明，仍占布局宽度，窄屏会撑出横向滚动条 */
	.bb-tip:not(:hover, :focus-within)::before,
	.bb-tip:not(:hover, :focus-within)::after {
		display: none;
	}
	.bb-tip-btn {
		display: inline-grid;
		place-items: center;
		width: 24px;
		height: 24px;
		/* 命中区 24px，版面仍按 18px 排 */
		margin: -3px;
		border-radius: 50%;
		color: var(--bb-subtle);
		cursor: help;
	}
	.bb-tip-btn:hover,
	.bb-tip-btn:focus-visible {
		color: var(--bb-link);
	}
</style>
