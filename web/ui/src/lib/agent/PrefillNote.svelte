<script lang="ts">
	// Inline notice under a form the assistant has filled in. The form was only
	// drafted; the person still checks it and presses the submit button.
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';

	let { show, onundo, ondismiss }: { show: boolean; onundo?: () => void; ondismiss: () => void } =
		$props();
</script>

{#if show}
	<p
		role="status"
		class="prefill-note bb-flash flex flex-wrap items-center gap-x-3 gap-y-1 rounded-md border px-3 py-2 text-[0.8125rem]"
	>
		<Icon name="info" class="size-4 shrink-0 text-primary" />
		<span class="min-w-0 flex-1">{m.prefill_note()}</span>
		{#if onundo}<button type="button" class="btn btn-ghost btn-xs" onclick={onundo}
				>{m.prefill_undo()}</button
			>{/if}
		<button type="button" class="btn btn-ghost btn-xs" onclick={ondismiss}
			>{m.prefill_dismiss()}</button
		>
	</p>
{/if}

<style>
	.prefill-note {
		border-color: color-mix(in oklch, var(--color-primary) 40%, var(--color-base-300));
		background: color-mix(in oklch, var(--color-primary) 7%, var(--color-base-100));
	}
</style>
