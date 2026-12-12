<script lang="ts">
	import AgentSettings from '../../../lib/agent/AgentSettings.svelte';
	import { acc } from '../../../lib/dash/store';
	import * as m from '../../../lib/paraglide/messages.js';
	import { localizeHref } from '../../../lib/paraglide/runtime';
	import { site } from '../../../lib/stores/site';
	import { PageHeader, EmptyState } from '../../../lib/ui';
</script>

<svelte:head><title>{m.agent_settings_title()} · Banbot</title></svelte:head>

{#if $site.apiReady && $acc.account && $acc.token}
	{#key JSON.stringify([$acc.url, $acc.account, $acc.token])}
		<AgentSettings live={true} botURL={$acc.url} />
	{/key}
{:else}
	<div class="bb-page bb-page-narrow">
		<PageHeader title={m.agent_settings_title()} />
		{#if !$site.apiReady}
			<p role="status" class="flex items-center gap-2 text-[0.8125rem] bb-muted">
				<span class="loading loading-spinner loading-xs" aria-hidden="true"
				></span>{m.agent_loading()}
			</p>
		{:else}
			<EmptyState icon="academic" title={m.agent_settings_no_account()}>
				<a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
			</EmptyState>
		{/if}
	</div>
{/if}
