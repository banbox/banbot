<script lang="ts">
	import AgentSettings from '../../../lib/agent/AgentSettings.svelte';
	import * as m from '../../../lib/paraglide/messages.js';
</script>

<svelte:head><title>{m.agent_settings_title()} · Banbot</title></svelte:head>

<AgentSettings live={false} />
