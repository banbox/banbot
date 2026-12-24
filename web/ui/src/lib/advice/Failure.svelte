<script lang="ts">
	// A failed question: the stable code in words, what to do, and the text. The text may quote a provider: plain and isolated.
	import * as m from '$lib/paraglide/messages.js';
	import Text from './Text.svelte';
	import { parseError } from './logic';
	import { failureHint, failureLabel } from './labels';

	// last heads it as the latest failure; one decision's own error has no such heading
	let { error, last = false }: { error: string; last?: boolean } = $props();
	const failure = $derived(parseError(error));
	const hint = $derived(failureHint(failure.code));
</script>

<div>
	<p>
		{#if last}<span class="bb-subtle">{m.advice_last_error()}</span>{/if}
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
