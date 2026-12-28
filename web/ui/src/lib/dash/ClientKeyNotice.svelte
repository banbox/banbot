<script lang="ts">
	// Says that a request came from a connected AI client and through which key.
	import * as m from '$lib/paraglide/messages';
	import { Notice } from '$lib/ui';

	let { key }: { key: { id: string; label?: string; owner?: string } } = $props();
</script>

<Notice tone="warn" compact>
	<p class="font-medium">{m.ux7_ap_client_note()}</p>
	<dl class="bb-dl mt-1">
		<dt>{m.ux7_ap_client_key()}</dt>
		<dd class="wrap-anywhere">{key.label ? `${key.label} (${key.id})` : key.id}</dd>
		{#if key.owner}
			<dt>{m.ux7_ap_client_owner()}</dt>
			<dd class="wrap-anywhere">{key.owner}</dd>
		{/if}
	</dl>
</Notice>
