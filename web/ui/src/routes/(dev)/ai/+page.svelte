<script lang="ts">
	import ConnectAI from '$lib/ai/ConnectAI.svelte';
	import * as m from '$lib/paraglide/messages.js';
</script>

<svelte:head><title>{m.ai_title()} · Banbot</title></svelte:head>

<ConnectAI live={false} />
