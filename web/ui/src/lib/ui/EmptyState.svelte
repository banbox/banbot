<script lang="ts">
	/**
	 * 空态 / 加载态 / 错误态。
	 *   <EmptyState title={m.xxx_empty()} description="怎样让它出现" icon="chart-bar">主操作按钮</EmptyState>
	 *   <EmptyState compact title="暂无成交" />                表格或小面板内的一行空态
	 *   <EmptyState tone="filtered" title="没有符合条件的结果" onclear={reset} />   带「清除筛选」
	 *   <EmptyState tone="loading" title={m.loading()} />      spinner
	 *   <EmptyState tone="error" title={err} onretry={reload} />   带「重试」
	 * 约定：空态给出一句「怎样让它出现」和至少一个主操作。
	 */
	import type { Snippet } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';

	interface Props {
		title: string;
		/** 说明这里将出现什么，以及怎样让它出现 */
		description?: string;
		icon?: string;
		tone?: 'neutral' | 'error' | 'loading' | 'filtered';
		/** 紧凑：小面板/表格内使用，内边距 1rem，无图标 */
		compact?: boolean;
		/** tone=filtered 时显示「清除筛选」 */
		onclear?: () => void;
		/** tone=error 时显示「重试」 */
		onretry?: () => void;
		/** 下一步操作 */
		children?: Snippet;
	}
	let {
		title,
		description,
		icon,
		tone = 'neutral',
		compact = false,
		onclear,
		onretry,
		children
	}: Props = $props();
</script>

<div
	class="bb-empty"
	class:is-error={tone === 'error'}
	class:is-compact={compact}
	role={tone === 'error' ? 'alert' : 'status'}
	aria-busy={tone === 'loading' ? 'true' : undefined}
>
	{#if tone === 'loading'}
		<span class="loading loading-spinner loading-sm text-primary" aria-hidden="true"></span>
	{:else if icon && !compact}
		<Icon name={icon} class="size-6" />
	{/if}
	<p class="bb-empty-title">{title}</p>
	{#if description}<p class="bb-empty-desc">{description}</p>{/if}
	{#if children || (tone === 'filtered' && onclear) || (tone === 'error' && onretry)}
		<div class="bb-empty-actions">
			{#if tone === 'filtered' && onclear}
				<button type="button" class="btn btn-sm" onclick={onclear}>{m.ui_clear_filter()}</button>
			{/if}
			{#if tone === 'error' && onretry}
				<button type="button" class="btn btn-sm" onclick={onretry}>{m.ui_retry()}</button>
			{/if}
			{#if children}{@render children()}{/if}
		</div>
	{/if}
</div>

<style>
	.bb-empty {
		display: flex;
		flex-direction: column;
		align-items: center;
		gap: 0.375rem;
		padding: 2.5rem 1rem;
		color: var(--bb-subtle);
		text-align: center;
	}
	.bb-empty.is-compact {
		gap: 0.25rem;
		padding: 1rem;
	}
	.bb-empty-title {
		font-size: 0.875rem;
		font-weight: 600;
		color: var(--color-base-content);
		overflow-wrap: anywhere;
	}
	.is-compact .bb-empty-title {
		font-size: var(--text-label);
		font-weight: 500;
		color: var(--bb-muted);
	}
	.is-error .bb-empty-title {
		color: var(--bb-down);
	}
	.bb-empty-desc {
		max-width: 52ch;
		font-size: var(--text-label);
		color: var(--bb-muted);
	}
	.bb-empty-actions {
		display: flex;
		flex-wrap: wrap;
		justify-content: center;
		gap: 0.5rem;
		margin-top: 0.625rem;
	}
	.is-compact .bb-empty-actions {
		margin-top: 0.375rem;
	}
</style>
