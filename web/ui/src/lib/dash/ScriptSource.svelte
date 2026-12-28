<script lang="ts">
	// The source of the script version an approval is about, loaded when opened.
	import * as m from '$lib/paraglide/messages';
	import { scriptApi } from '$lib/script/api';
	import { visibleText } from './ai-safety-logic';

	let { name, version }: { name: string; version: number } = $props();
	let source = $state<string>();
	let failed = $state(false);

	async function load(open: boolean) {
		if (!open || source !== undefined) return;
		failed = false;
		const r = await scriptApi(true).get(name, version);
		const text = r.data?.source ?? r.source;
		if (r.code === 200 && typeof text === 'string') source = visibleText(text);
		else failed = true;
	}
</script>

<details ontoggle={(e) => void load((e.currentTarget as HTMLDetailsElement).open)}>
	<summary class="cursor-pointer select-none">{m.ais_source_show({ version })}</summary>
	{#if failed}
		<p class="mt-1 text-error" role="alert">{m.ais_source_error()}</p>
	{:else if source === undefined}
		<p class="mt-1 bb-muted" role="status">{m.loading()}</p>
	{:else}
		<!-- svelte-ignore a11y_no_noninteractive_tabindex (the box scrolls) -->
		<pre
			class="mt-1 max-h-72 overflow-auto rounded-box border border-base-300 bg-base-100 p-2 text-xs"
			tabindex="0">{source}</pre>
	{/if}
</details>
