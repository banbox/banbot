<script lang="ts">
	/**
	 * 紧凑筛选条：行内「标签 + 控件」，flex-wrap，末尾提交按钮；表单语义，回车即提交。
	 *   <FilterBar onsubmit={load} busy={loading} error={formErr}>
	 *     <label><span>{m.symbol()}</span><input class="input input-sm" bind:value={sym} /></label>
	 *     <label><span>{m.status()}</span><select class="select select-sm">…</select></label>
	 *   </FilterBar>
	 * 控件有错误时自己设 aria-invalid="true"（输入框边框会变红），整体错误文字用 error。
	 * 不传 onsubmit 则不渲染提交按钮（纯容器）；actions 放在提交按钮之后（重置、导出等）。
	 */
	import type { Snippet } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';

	interface Props {
		onsubmit?: () => void;
		/** 提交按钮文案，默认「查询」 */
		submitLabel?: string;
		busy?: boolean;
		error?: string | null;
		class?: string;
		actions?: Snippet;
		children: Snippet;
	}
	let {
		onsubmit,
		submitLabel,
		busy = false,
		error = null,
		class: classes = '',
		actions,
		children
	}: Props = $props();
</script>

<form
	class="bb-filterbar {classes}"
	onsubmit={(e) => {
		e.preventDefault();
		onsubmit?.();
	}}
>
	{@render children()}
	{#if onsubmit}
		<button type="submit" class="btn btn-primary btn-sm" disabled={busy}>
			{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
			{submitLabel ?? m.query()}
		</button>
	{/if}
	{#if actions}{@render actions()}{/if}
	{#if error}<span class="bb-filterbar-error" role="alert">{error}</span>{/if}
</form>

<style>
	.bb-filterbar {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.5rem 0.75rem;
		min-width: 0;
	}
	.bb-filterbar :global(label) {
		display: inline-flex;
		align-items: center;
		gap: 0.375rem;
		min-width: 0;
		font-size: var(--text-label);
		color: var(--bb-muted);
	}
	.bb-filterbar-error {
		flex-basis: 100%;
		font-size: var(--text-label);
		color: var(--bb-down);
	}
</style>
