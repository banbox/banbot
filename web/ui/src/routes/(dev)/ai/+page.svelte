<script lang="ts">
	import ConnectAI from '$lib/ai/ConnectAI.svelte';
	import PendingConfirms from '$lib/ai/PendingConfirms.svelte';
	import * as m from '$lib/paraglide/messages.js';
</script>

<svelte:head><title>{m.ai_title()} · Banbot</title></svelte:head>

<PendingConfirms />
<ConnectAI live={false} />
