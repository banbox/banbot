<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';

	// shows the server's history_shared_across_accounts of the reads behind a page
	let { show }: { show: unknown } = $props();
</script>

{#if show}<p class="text-xs bb-muted">{m.ux23_shared_history()}</p>{/if}
