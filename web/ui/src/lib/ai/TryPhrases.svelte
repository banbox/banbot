<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import Icon from '$lib/Icon.svelte';

	let { live }: { live: boolean } = $props();
	type Kind = 'read' | 'operate' | 'approve';
	const research: [() => string, Kind][] = [
		[m.ai_ex_dev_1, 'read'],
		[m.ai_ex_dev_2, 'read'],
		[m.ai_ex_dev_3, 'read'],
		[m.ai_ex_dev_4, 'read'],
		[m.ai_ex_dev_5, 'operate'],
		[m.ai_ex_dev_6, 'operate'],
		[m.ai_ex_dev_7, 'operate']
	];
	const running: [() => string, Kind][] = [
		[m.ai_ex_live_1, 'read'],
		[m.ai_ex_live_2, 'read'],
		[m.ai_ex_live_3, 'read'],
		[m.ai_ex_live_4, 'read'],
		[m.ai_ex_live_5, 'read'],
		[m.ai_ex_live_6, 'approve'],
		[m.ai_ex_live_7, 'approve']
	];
	const items = $derived(live ? running : research);
	const kindLabel = (k: Kind) =>
		k === 'read' ? m.ai_ex_read() : k === 'operate' ? m.ai_ex_operate() : m.ai_ex_approve();
	let copied = $state(-1);
	let timer: ReturnType<typeof setTimeout> | undefined;

	async function copy(i: number, text: string) {
		try {
			await navigator.clipboard.writeText(text);
			copied = i;
			clearTimeout(timer);
			timer = setTimeout(() => (copied = -1), 1800);
		} catch {
			/* 无法写入剪贴板时保持原状，文字本身可以选中复制 */
		}
	}
</script>

<ul class="m-0 list-none p-0">
	{#each items as [text, kind], i (i)}
		<li class="border-b border-base-300 last:border-b-0">
			<button type="button" class="phrase" onclick={() => copy(i, text())}>
				<span class="min-w-0 flex-1 text-left">{text()}</span>
				<span class="shrink-0 text-xs bb-subtle">{kindLabel(kind)}</span>
				<span class="flex w-16 shrink-0 items-center justify-end gap-1 text-xs" aria-hidden="true">
					{#if copied === i}<Icon name="check" class="size-3.5" /><span class="font-medium"
							>{m.ai_try_copied()}</span
						>{:else}<Icon name="doc-copy" class="phrase-copy size-3.5 bb-subtle" />{/if}
				</span>
			</button>
		</li>
	{/each}
</ul>
<p class="sr-only" role="status">{copied >= 0 ? m.ai_try_copied() : ''}</p>

<style>
	.phrase {
		display: flex;
		align-items: center;
		gap: 0.75rem;
		width: 100%;
		min-height: 2.25rem;
		padding: 0.375rem 1rem;
		font-size: 0.8125rem;
		cursor: pointer;
		transition: background-color 150ms var(--bb-ease);
	}
	.phrase :global(.phrase-copy) {
		opacity: 0.5;
	}
	.phrase:hover :global(.phrase-copy) {
		opacity: 1;
	}
	.phrase:hover {
		background: var(--bb-hover);
	}
	.phrase:focus-visible {
		outline: 2px solid var(--color-primary);
		outline-offset: -2px;
	}
</style>
