<script lang="ts">
	// Says that a request came from a connected AI client and through which key.
	import * as m from '$lib/paraglide/messages';
	import { Notice } from '$lib/ui';
	import { visibleText } from './ai-safety-logic';

	let {
		key,
		effect = 'run'
	}: {
		key: { id: string; label?: string; owner?: string };
		/** What approving does: run the request, grant a permission, or change a script. */
		effect?: 'run' | 'grant' | 'change';
	} = $props();
	const notes = {
		run: m.ux7_ap_client_note,
		grant: m.ux7_ap_client_grant_note,
		change: m.ux7_ap_client_change_note
	};
</script>

<Notice tone="warn" compact>
	<p class="font-medium">{notes[effect]()}</p>
	<dl class="bb-dl mt-1">
		<dt>{m.ux7_ap_client_key()}</dt>
		<dd class="wrap-anywhere">
			{key.label ? `${visibleText(key.label)} (${key.id})` : key.id}
		</dd>
		{#if key.owner}
			<dt>{m.ux7_ap_client_owner()}</dt>
			<dd class="wrap-anywhere">{key.owner}</dd>
		{/if}
	</dl>
</Notice>
