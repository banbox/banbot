<script lang="ts">
	/** 详情抽屉内的可复制 ID：等宽、可折行，带复制按钮；空值显示 `-`。 */
	import { CopyButton } from '$lib/ui';

	let { value }: { value: string | number | undefined | null } = $props();
</script>

{#if value !== undefined && value !== null && value !== ''}
	<span class="inline-flex max-w-full items-center gap-1">
		<span class="min-w-0 font-mono wrap-anywhere">{value}</span>
		<CopyButton text={String(value)} class="shrink-0" />
	</span>
{:else}-{/if}
