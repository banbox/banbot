<script lang="ts">
	// The last failed question. The text may quote a provider: plain and isolated.
	import * as m from '$lib/paraglide/messages.js';
	import Text from './Text.svelte';
	import { parseError } from './logic';
	import { failureHint, failureLabel } from './labels';

	let { error }: { error: string } = $props();
	const failure = $derived(parseError(error));
	const hint = $derived(failureHint(failure.code));
</script>

<div>
	<p>
		<span class="bb-subtle">{m.advice_last_error()}</span>
		{#if failure.code}<span class="font-semibold">{failureLabel(failure.code)}</span>
			<code class="bb-subtle text-xs">{failure.code}</code>{/if}
	</p>
	{#if failure.text}<p><Text text={failure.text} /></p>{/if}
	{#if hint}
		<p class="bb-muted">
			{hint}
			{#if failure.entry}{m.ux8_hint_entry()} <bdi>{failure.entry}</bdi>{/if}
		</p>
	{/if}
</div>
