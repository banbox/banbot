<script lang="ts">
	/**
	 * 表格内的空/加载/错误行，取代 <tr><td colspan class="bb-muted py-6 text-center">。
	 *   <tbody>{#if !rows.length}<EmptyRow colspan={8} title={m.xxx()} />{/if}…</tbody>
	 * 其余 props 同 EmptyState（默认 compact）。
	 */
	import type { ComponentProps } from 'svelte';
	import EmptyState from './EmptyState.svelte';

	let {
		colspan,
		compact = true,
		...rest
	}: { colspan: number } & ComponentProps<typeof EmptyState> = $props();
</script>

<tr class="bb-empty-row">
	<td {colspan}><EmptyState {compact} {...rest} /></td>
</tr>

<style>
	.bb-empty-row:hover > td {
		background: transparent;
	}
</style>
