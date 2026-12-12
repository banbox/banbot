<script lang="ts">
	import { CLIENT_IDS, type ClientId } from './connect';
	import { clientLabel } from './text';
	import * as m from '$lib/paraglide/messages.js';

	let {
		value = $bindable('claude-code'),
		disabled = false
	}: { value?: ClientId; disabled?: boolean } = $props();
</script>

<fieldset class="m-0 min-w-0 border-0 p-0" {disabled}>
	<legend class="mb-1.5 p-0 text-[0.8125rem] font-medium">{m.ai_client_label()}</legend>
	<div class="flex flex-wrap gap-1.5">
		{#each CLIENT_IDS as id (id)}
			<label class="pill">
				<input type="radio" name="ai-client" class="sr-only" value={id} bind:group={value} />
				{clientLabel(id)}
			</label>
		{/each}
	</div>
</fieldset>

<style>
	.pill {
		display: inline-flex;
		align-items: center;
		min-height: 1.75rem;
		padding: 0 0.75rem;
		border: 1px solid var(--color-base-300);
		border-radius: var(--radius-field);
		background: var(--color-base-100);
		font-size: 0.8125rem;
		cursor: pointer;
		transition:
			background-color 150ms var(--bb-ease),
			border-color 150ms var(--bb-ease),
			color 150ms var(--bb-ease);
	}
	.pill:hover {
		background: var(--bb-hover);
	}
	.pill:has(:checked) {
		background: var(--bb-selected);
		border-color: var(--color-primary);
		color: var(--bb-link);
		font-weight: 500;
	}
	.pill:has(:focus-visible) {
		outline: 2px solid var(--color-primary);
		outline-offset: 2px;
	}
	fieldset:disabled .pill {
		opacity: 0.5;
		cursor: not-allowed;
	}
	fieldset:disabled .pill:hover {
		background: var(--color-base-100);
	}
</style>
