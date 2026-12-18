<script lang="ts">
	/**
	 * 面板：1px 边线容器 + 可选头部、工具条、页脚。
	 *   <Panel title={m.xxx()} count={rows.length} hint="一句口径说明">…</Panel>
	 *   <Panel title="订单" flush maxHeight="min(70dvh,40rem)">表格</Panel>   贴边表格；表头吸附需要限高
	 *   <Panel title="…" loading={loading && !data}>…</Panel>                  骨架代替内容
	 *   <Panel title="…" error={err} onretry={reload}>…</Panel>                错误态代替内容
	 * actions 在头部右侧（窄屏换行）；toolbar 是头下、内容上的筛选条；meta 在标题后放状态标记；
	 * footer 放分页或提交按钮，stickyFooter 让它吸在面板底部。
	 * 折叠请用 <Disclosure variant="panel">。
	 */
	import type { Snippet } from 'svelte';
	import EmptyState from './EmptyState.svelte';
	import Skeleton from './Skeleton.svelte';
	import Tip from './Tip.svelte';

	interface Props {
		title?: string;
		/** 标题元素的 id，供 aria-labelledby 引用 */
		titleId?: string;
		/** 面板根元素的 id，供锚点跳转 */
		id?: string;
		/** 标题旁的计数或状态 */
		count?: number | string;
		/** 标题旁 info 图标的悬浮说明 */
		hint?: string;
		/** 标题之后的状态标记 */
		meta?: Snippet;
		/** 面板头部右侧的操作或筛选 */
		actions?: Snippet;
		/** 头与内容之间的筛选条 */
		toolbar?: Snippet;
		/** flush：内容贴边（表格、图表）；默认带内边距 */
		flush?: boolean;
		/** 紧凑头部与内边距 */
		dense?: boolean;
		/** flush 面板的最大高度（CSS 值）；含 table-pin-rows 时默认 min(70dvh,40rem) */
		maxHeight?: string;
		/** 显示骨架代替内容 */
		loading?: boolean;
		/** 非空时显示错误态代替内容 */
		error?: string | null;
		onretry?: () => void;
		/** 面板底部的操作区或分页 */
		footer?: Snippet;
		stickyFooter?: boolean;
		class?: string;
		children: Snippet;
	}
	let {
		title,
		titleId,
		id,
		count,
		hint,
		meta,
		actions,
		toolbar,
		flush = false,
		dense = false,
		maxHeight,
		loading = false,
		error = null,
		onretry,
		footer,
		stickyFooter = false,
		class: classes = '',
		children
	}: Props = $props();
</script>

<section
	class="bb-panel {classes}"
	class:is-dense={dense}
	{id}
	style={maxHeight ? `--bb-panel-max-h:${maxHeight}` : undefined}
>
	{#if title || actions || meta}
		<div class="bb-panel-head">
			{#if title}
				<div class="bb-panel-titlebox">
					<h2 class="bb-panel-title" id={titleId}>
						<span class="bb-panel-title-text" {title}>{title}</span>{#if count !== undefined}<span
								class="bb-panel-count">{count}</span
							>{/if}
					</h2>
					{#if hint}<Tip text={hint} />{/if}
				</div>
			{/if}
			{#if meta}{@render meta()}{/if}
			{#if actions}<div class="bb-toolbar bb-panel-actions">{@render actions()}</div>{/if}
		</div>
	{/if}
	{#if toolbar}<div class="bb-panel-toolbar">{@render toolbar()}</div>{/if}
	{#if error}
		<EmptyState tone="error" compact title={error} {onretry} />
	{:else if loading}
		<div class={flush ? 'bb-panel-flush' : 'bb-panel-body'}>
			<Skeleton variant={flush ? 'rows' : 'lines'} />
		</div>
	{:else}
		<div class={flush ? 'bb-panel-flush' : 'bb-panel-body'}>{@render children()}</div>
	{/if}
	{#if footer}<div class="bb-panel-foot" class:is-sticky={stickyFooter}>
			{@render footer()}
		</div>{/if}
</section>

<style>
	.bb-panel-titlebox {
		display: flex;
		align-items: center;
		gap: 0.25rem;
		min-width: 0;
		max-width: 100%;
		margin-right: auto;
	}
	.bb-panel-title {
		min-width: 0;
		display: flex;
		align-items: baseline;
		margin-right: 0;
	}
	.bb-panel-title-text {
		min-width: 0;
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
	}
	.bb-panel-actions {
		margin-left: auto;
		min-width: 0;
	}
	.bb-panel-toolbar {
		display: flex;
		align-items: center;
		flex-wrap: wrap;
		gap: 0.5rem 0.75rem;
		padding: 0.5rem 1rem;
		border-bottom: 1px solid var(--color-base-300);
	}
	.is-dense .bb-panel-head {
		min-height: 2.25rem;
	}
	.is-dense :global(.bb-panel-body) {
		padding: 0.75rem;
	}
	.bb-panel-foot {
		display: flex;
		align-items: center;
		flex-wrap: wrap;
		justify-content: flex-end;
		gap: 0.5rem;
		padding: 0.5rem 0.75rem;
		border-top: 1px solid var(--color-base-300);
		border-radius: 0 0 var(--radius-box) var(--radius-box);
	}
	.bb-panel-foot.is-sticky {
		position: sticky;
		bottom: 0;
		z-index: var(--bb-z-sticky);
		background: var(--color-base-100);
	}
	.bb-panel-count {
		margin-left: 0.5rem;
		flex: none;
		color: var(--bb-subtle);
		font-weight: 400;
		font-variant-numeric: tabular-nums;
	}
</style>
