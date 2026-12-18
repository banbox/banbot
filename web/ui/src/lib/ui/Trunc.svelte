<script lang="ts">
	/**
	 * 截断文本：单行（或 2/3 行）省略，自动补 title，可选等宽与复制。
	 *   <Trunc text={symbol} max="12rem" />
	 *   <Trunc text={orderId} mono copy />          ID/哈希：等宽小字 + 悬停出现复制
	 *   <Trunc text={note} lines={2} />             多行省略
	 * max 省略时取 --bb-trunc-max，再没有就占满父级宽度（父级需 min-width:0）。
	 */
	import CopyButton from './CopyButton.svelte';

	interface Props {
		text: string | number | null | undefined;
		max?: string;
		mono?: boolean;
		copy?: boolean;
		lines?: 1 | 2 | 3;
		title?: string;
		class?: string;
	}
	let {
		text,
		max,
		mono = false,
		copy = false,
		lines = 1,
		title,
		class: classes = ''
	}: Props = $props();
	const str = $derived(text === null || text === undefined || text === '' ? '-' : String(text));
	const style = $derived(
		(max ? `--bb-trunc-max:${max};` : '') + (lines > 1 ? `--bb-trunc-lines:${lines};` : '')
	);
</script>

{#if copy && str !== '-'}
	<span class="bb-trunc-copy">
		<span
			class="{lines > 1 ? 'bb-trunc-lines' : 'bb-trunc'} {mono ? 'bb-id' : ''} {classes}"
			{style}
			title={title ?? str}>{str}</span
		>
		<CopyButton text={str} class="bb-trunc-btn" />
	</span>
{:else}
	<span
		class="{lines > 1 ? 'bb-trunc-lines' : 'bb-trunc'} {mono ? 'bb-id' : ''} {classes}"
		{style}
		title={title ?? str}>{str}</span
	>
{/if}

<style>
	.bb-trunc-copy {
		display: inline-flex;
		align-items: center;
		gap: 0.125rem;
		max-width: 100%;
		min-width: 0;
	}
	.bb-trunc-copy :global(.bb-trunc-btn) {
		flex: none;
		opacity: 0;
		transition: opacity 120ms var(--bb-ease);
	}
	.bb-trunc-copy:hover :global(.bb-trunc-btn),
	.bb-trunc-copy :global(.bb-trunc-btn:focus-visible) {
		opacity: 1;
	}
	@media (pointer: coarse) {
		.bb-trunc-copy :global(.bb-trunc-btn) {
			opacity: 1;
		}
	}
</style>
