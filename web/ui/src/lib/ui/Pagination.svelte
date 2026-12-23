<script lang="ts">
	/**
	 * 分页条：每页条数下拉 + 共 N 条 + 首页/上一页/页码/下一页/末页。
	 *   <Pagination {total} {page} {pageSize} onpage={(p) => (page = p)} onsize={(n) => { pageSize = n; page = 1; }} />
	 * total 未知（服务端只给「还有没有下一页」）时传 total=0 并用 nextDisabled 控制；此时不显示总数与末页。
	 * 适合放进 Panel 的 footer；dense 缩小控件。旧写法 {@render pagination(...)} 仍可用（Snippets.svelte 内部委托到这里）。
	 */
	import * as m from '$lib/paraglide/messages.js';

	interface Props {
		total?: number;
		page: number;
		pageSize: number;
		pageSizes?: number[];
		nextDisabled?: boolean;
		/** keyset-paged lists cannot jump to an arbitrary page */
		hideLast?: boolean;
		onpage: (page: number) => void;
		onsize?: (size: number) => void;
		dense?: boolean;
		class?: string;
	}
	let {
		total = 0,
		page,
		pageSize,
		pageSizes = [20, 50, 100, 200],
		nextDisabled = false,
		hideLast = false,
		onpage,
		onsize,
		dense = false,
		class: classes = ''
	}: Props = $props();

	const pages = $derived(total > 0 && pageSize > 0 ? Math.max(1, Math.ceil(total / pageSize)) : 0);
	const sizes = $derived(
		pageSizes.includes(pageSize) ? pageSizes : [...pageSizes, pageSize].sort((a, b) => a - b)
	);
	const atFirst = $derived(page <= 1);
	const atLast = $derived(nextDisabled || (pages > 0 && page >= pages));
	const btn = $derived(dense ? 'btn-xs' : 'btn-sm');
</script>

<nav class="bb-pagination {classes}" aria-label={m.ui_page_nav()}>
	<div class="bb-pagination-info">
		{#if onsize}
			<select
				class="select select-{dense ? 'xs' : 'sm'} w-auto"
				aria-label={m.page_size()}
				value={pageSize}
				onchange={(e) => onsize(Number(e.currentTarget.value))}
			>
				{#each sizes as n (n)}
					<option value={n}>{m.ui_page_size_option({ n })}</option>
				{/each}
			</select>
		{/if}
		{#if total > 0}<span class="bb-muted num">{m.ui_page_total({ total: String(total) })}</span
			>{/if}
	</div>
	<div class="join">
		<button
			type="button"
			class="join-item btn {btn}"
			disabled={atFirst}
			aria-label={m.ui_page_first()}
			onclick={() => onpage(1)}>«</button
		>
		<button
			type="button"
			class="join-item btn {btn}"
			disabled={atFirst}
			onclick={() => onpage(page - 1)}
		>
			{m.prev_page()}
		</button>
		<span class="join-item num bb-pagination-page bb-muted">
			{page}{#if pages > 0}&nbsp;/&nbsp;{pages}{/if}
		</span>
		<button
			type="button"
			class="join-item btn {btn}"
			disabled={atLast}
			onclick={() => onpage(page + 1)}
		>
			{m.next_page()}
		</button>
		{#if pages > 0 && !hideLast}
			<button
				type="button"
				class="join-item btn {btn}"
				disabled={atLast}
				aria-label={m.ui_page_last()}
				onclick={() => onpage(pages)}>»</button
			>
		{/if}
	</div>
</nav>

<style>
	.bb-pagination {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		justify-content: space-between;
		gap: 0.5rem 1rem;
		width: 100%;
		font-size: var(--text-label);
	}
	.bb-pagination-info {
		display: flex;
		align-items: center;
		gap: 0.75rem;
	}
	.bb-pagination-page {
		display: inline-flex;
		align-items: center;
		padding-inline: 0.75rem;
		border-block: 1px solid var(--bb-field-border);
	}
</style>
