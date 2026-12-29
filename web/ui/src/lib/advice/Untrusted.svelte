<script lang="ts">
	// Text written by a model or a caller: plain text only, isolated from the direction of the page, bounded
	// until the reader expands it. Never render it as markup.
	import { previewText, visibleText } from './logic';

	let {
		text,
		limit = 200,
		block = false,
		more,
		less
	}: {
		text: string;
		limit?: number;
		block?: boolean;
		more: string;
		less: string;
	} = $props();
	let open = $state(false);
	const shown = $derived(previewText(text, limit));
</script>

{#if block}
	<pre class="untrusted block"><bdi
			>{visibleText(open ? text : shown.text)}{shown.cut && !open ? '…' : ''}</bdi
		></pre>
{:else}
	<bdi class="untrusted">{visibleText(open ? text : shown.text)}{shown.cut && !open ? '…' : ''}</bdi
	>
{/if}
{#if shown.cut}
	<button
		type="button"
		class="link link-primary text-xs"
		aria-expanded={open}
		onclick={() => (open = !open)}>{open ? less : more}</button
	>
{/if}

<style>
	.untrusted {
		unicode-bidi: isolate;
		white-space: pre-wrap;
		overflow-wrap: anywhere;
	}
	.block {
		max-height: 18rem;
		overflow: auto;
		padding: 0.5rem;
		border-radius: 0.25rem;
		background: var(--color-base-200);
		font-size: 0.75rem;
	}
</style>
