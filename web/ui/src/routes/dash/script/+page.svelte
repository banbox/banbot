<script lang="ts">
	import ScriptManager from '$lib/script/ScriptManager.svelte';
	import * as m from '$lib/paraglide/messages.js';
</script>

<svelte:head><title>{m.sc_title()} · Banbot</title></svelte:head>

<!-- Live accounts: read-only list, versions and diff. Changes go through dashboard approvals. -->
<ScriptManager live={true} />
