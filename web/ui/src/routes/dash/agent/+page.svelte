<script lang="ts">
	import AgentSettings from '../../../lib/agent/AgentSettings.svelte';
	import { acc } from '../../../lib/dash/store';
	import * as m from '../../../lib/paraglide/messages.js';
	import { localizeHref } from '../../../lib/paraglide/runtime';
	import { site } from '../../../lib/stores/site';
</script>

<svelte:head><title>{m.agent_settings_title()} · Banbot</title></svelte:head>

{#if $site.apiReady && $acc.account && $acc.token}
	{#key JSON.stringify([$acc.url, $acc.account, $acc.token])}
		<AgentSettings live={true} botURL={$acc.url} />
	{/key}
{:else}
	<div class="mx-auto w-full max-w-4xl space-y-3 px-3 py-5 sm:px-6 sm:py-7">
		<h1 class="text-xl font-semibold">{m.agent_settings_title()}</h1>
		{#if !$site.apiReady}
			<p role="status" class="text-sm">{m.agent_loading()}</p>
		{:else}
			<p class="text-sm">{m.agent_settings_no_account()}</p>
			<a class="link link-primary text-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
		{/if}
	</div>
{/if}
