<script lang="ts">
	import type { Snippet } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import Tip from './Tip.svelte';

	interface Props {
		title: string;
		/** 一句话说明当前页面的用途或范围（建议 40 字内），可省略 */
		description?: string;
		/** 把 description 折成标题旁的 info 提示，页头不再占一行；compact 时自动如此 */
		descriptionTip?: boolean;
		/** 标题旁 info 图标的悬浮说明（较长的页面口径放这里） */
		hint?: string;
		/** 紧凑：标题 1rem、无最小高度、说明折成提示，供铺满视口的工作页使用 */
		compact?: boolean;
		/** 标题含 symbol/ID/路径时用等宽字体 */
		titleMono?: boolean;
		/** 吸顶（top 为顶栏高度），长页面使用 */
		sticky?: boolean;
		/** 返回上级页面的链接与名称 */
		backHref?: string;
		backLabel?: string;
		/** 标题右侧的状态标记，例如环境或运行状态 */
		meta?: Snippet;
		/** 页面级操作，主操作放最后 */
		actions?: Snippet;
		/** 标题下方的页内导航（tabs）或筛选条 */
		children?: Snippet;
	}
	let {
		title,
		description,
		descriptionTip = false,
		hint,
		compact = false,
		titleMono = false,
		sticky = false,
		backHref,
		backLabel,
		meta,
		actions,
		children
	}: Props = $props();
	const tipDesc = $derived(!!description && (descriptionTip || compact));
</script>

<header class="bb-page-header" class:is-compact={compact} class:is-sticky={sticky}>
	{#if backHref}
		<a href={backHref} class="bb-back"><Icon name="arrow-left" class="size-3.5" />{backLabel}</a>
	{/if}
	<div class="bb-page-header-row">
		<div class="bb-page-heading">
			<h1 class:font-mono={titleMono} {title}>{title}</h1>
			{#if tipDesc}<Tip text={description!} />{/if}
			{#if hint}<Tip text={hint} />{/if}
			{#if meta}{@render meta()}{/if}
		</div>
		{#if actions}<div class="bb-page-actions">{@render actions()}</div>{/if}
	</div>
	{#if description && !tipDesc}<p class="bb-page-desc">{description}</p>{/if}
	{#if children}<div class="bb-page-sub">{@render children()}</div>{/if}
</header>

<style>
	.bb-page-header {
		display: flex;
		flex-direction: column;
		gap: 0.25rem;
		min-width: 0;
	}
	.bb-back {
		display: inline-flex;
		align-items: center;
		gap: 0.25rem;
		align-self: flex-start;
		min-height: 1.75rem;
		margin-left: -0.25rem;
		padding-inline: 0.25rem;
		font-size: var(--text-caption);
		color: var(--bb-muted);
	}
	.bb-back:hover {
		color: var(--bb-link);
	}
	.bb-page-header-row {
		display: flex;
		align-items: center;
		flex-wrap: wrap;
		gap: 0.5rem 1rem;
		min-height: 2.25rem;
	}
	.bb-page-heading {
		display: flex;
		align-items: center;
		flex-wrap: wrap;
		gap: 0.5rem 0.625rem;
		margin-right: auto;
		min-width: 0;
	}
	h1 {
		font-size: 1.25rem;
		font-weight: 600;
		line-height: 1.3;
		letter-spacing: -0.01em;
		min-width: 0;
		max-width: 100%;
		overflow-wrap: anywhere;
	}
	/* 宽屏下长标题单行省略（title 属性给出全文）；窄屏仍允许换行 */
	@media (min-width: 640px) {
		h1 {
			overflow: hidden;
			text-overflow: ellipsis;
			white-space: nowrap;
		}
	}
	.is-compact h1 {
		font-size: 1rem;
	}
	.is-compact .bb-page-header-row {
		min-height: 0;
	}
	.is-sticky {
		position: sticky;
		top: var(--bb-topbar-h);
		z-index: var(--bb-z-sticky);
		padding-block: 0.5rem;
		background: var(--bb-ground);
		border-bottom: 1px solid var(--color-base-300);
	}
	.bb-page-actions {
		display: flex;
		align-items: center;
		flex-wrap: wrap;
		gap: 0.5rem;
	}
	.bb-page-desc {
		max-width: 72ch;
		font-size: var(--text-label);
		color: var(--bb-muted);
	}
	.bb-page-sub {
		margin-top: 0.5rem;
	}
</style>
