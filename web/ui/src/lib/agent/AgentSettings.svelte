<script lang="ts">
	import { onMount } from 'svelte';
	import Icon from '../Icon.svelte';
	import { getAccApi, getApi, postAccApi, postApi } from '../netio';
	import * as m from '../paraglide/messages.js';
	import { getLocale } from '../paraglide/runtime';
	import { mcpClients, mcpEndpoint, mcpSnippet, type AgentSettings, type MCPClient } from './settings';

	let { live, botURL }: { live: boolean; botURL?: string } = $props();
	let settings = $state<AgentSettings>();
	let loading = $state(true);
	let loadError = $state('');
	let testing = $state(false);
	let probe = $state<{ ok: boolean; reason: string }>();
	let client = $state<MCPClient>('claude');
	let transport = $state<'http' | 'stdio'>();
	let clipboard = $state('');
	let configField = $state<HTMLTextAreaElement>();
	const docs = $derived(`https://docs.banbot.site/${getLocale()}/advanced/mcp.html`);
	const endpoint = $derived(settings?.mcp.enabled ? mcpEndpoint(settings.mcp.url, botURL) : undefined);
	const useHTTP = $derived(!!endpoint && transport !== 'stdio');
	const snippet = $derived(mcpSnippet(client, useHTTP && endpoint && settings ? { url: endpoint, auth: settings.mcp.auth } : undefined));

	onMount(load);

	async function load() {
		loading = true;
		const result = live ? await getAccApi('/agent/settings') : await getApi('/dev/agent/settings');
		if (result.code === 200 && typeof result.model_configured === 'boolean' && result.mcp && Array.isArray(result.tools)) {
			settings = result as typeof result & AgentSettings;
			loadError = '';
		} else {
			loadError = requestError(result.code);
		}
		loading = false;
	}

	async function testModel() {
		if (testing) return;
		testing = true;
		probe = undefined;
		const result = live ? await postAccApi('/agent/model_test', null) : await postApi('/dev/agent/model_test', null);
		probe = result.code === 200
			? { ok: result.ok === true, reason: probeReason(result.reason) }
			: { ok: false, reason: requestError(result.code) };
		testing = false;
	}

	function requestError(code: number) {
		if (code === 401 || code === 403) return m.agent_settings_denied();
		if (code === 429) return m.agent_probe_rate_limit();
		return m.agent_settings_request_failed();
	}

	function probeReason(reason: string) {
		switch (reason) {
			case 'model_unconfigured': return m.agent_model_unconfigured();
			case 'timeout': return m.agent_probe_timeout();
			case 'authentication_failed': return m.agent_probe_auth_failed();
			case 'rate_limited': return m.agent_probe_rate_limit();
			case 'busy': return m.agent_busy();
			case 'provider_unavailable': return m.agent_probe_unavailable();
			default: return m.agent_probe_failed();
		}
	}

	async function copy(button: HTMLButtonElement) {
		try {
			await navigator.clipboard.writeText(snippet);
			clipboard = m.agent_snippet_copied();
		} catch {
			if (!configField) return;
			configField.focus();
			configField.select();
			if (document.execCommand('copy')) {
				button.focus();
				clipboard = m.agent_snippet_copied();
			} else {
				clipboard = m.agent_snippet_selected();
			}
		}
	}
</script>

<div class="mx-auto w-full max-w-4xl space-y-5 px-3 py-5 sm:px-6 sm:py-7">
	<header class="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-2">
		<h1 class="text-xl font-semibold">{m.agent_settings_title()}</h1>
		<a class="link link-primary text-sm" href={docs} target="_blank" rel="noreferrer">{m.agent_setup_guide()}</a>
	</header>

	{#if loading}
		<p role="status" class="flex items-center gap-2 text-sm">
			<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.agent_loading()}
		</p>
	{:else if loadError}
		<p role="alert" class="text-sm text-error">{loadError}</p>
		<button type="button" class="btn btn-outline btn-sm" onclick={load}>{m.agent_retry()}</button>
	{:else if settings}
		<section aria-labelledby="agent-model" class="space-y-3 border-t border-base-300 pt-4">
			<h2 id="agent-model" class="font-semibold">{m.agent_model_heading()}</h2>
			<dl class="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)] gap-2 text-sm">
				<dt>{m.account()}</dt>
				<dd class="wrap-anywhere font-medium">{settings.account || m.agent_workspace()}</dd>
				<dt>{m.agent_model_heading()}</dt>
				<dd class="font-medium">{settings.model_configured ? m.agent_model_configured() : m.agent_model_missing()}</dd>
				<dt>{m.agent_sharing_label()}</dt>
				<dd class="font-medium">{settings.share_trading_data ? m.agent_setting_on() : m.agent_setting_off()}</dd>
			</dl>
			<p class="text-sm text-base-content/75">{settings.share_trading_data ? m.wp15_agent_sharing_on() : m.wp15_agent_sharing_off()}</p>
			<p class="text-sm text-base-content/75">{m.agent_sharing_scope()}</p>
			{#if settings.model_configured}
				<div class="flex flex-wrap items-center gap-2">
					<button type="button" class="btn btn-outline btn-sm" onclick={testModel} disabled={testing}>
						{#if testing}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
						{testing ? m.agent_probe_loading() : m.agent_probe_button()}
					</button>
					{#if probe}
						<p role="status" class={probe.ok ? 'text-sm text-success' : 'text-sm text-error'}>{probe.ok ? m.agent_probe_success() : probe.reason}</p>
					{/if}
				</div>
				<p class="text-xs text-base-content/75">{m.agent_probe_scope()}</p>
			{:else}
				<p class="text-sm">{m.agent_model_unconfigured()}</p>
			{/if}
		</section>

		<section aria-labelledby="agent-mcp" class="space-y-3 border-t border-base-300 pt-4">
			<h2 id="agent-mcp" class="font-semibold">{m.agent_mcp_heading()}</h2>
			<div class="space-y-1 text-sm">
				<p>{m.agent_mcp_http()} · {settings.mcp.enabled ? m.agent_setting_on() : m.agent_setting_off()}</p>
				{#if endpoint}
					<code class="block wrap-anywhere font-mono text-xs">{endpoint}</code>
				{:else if settings.mcp.enabled}
					<p class="text-error">{m.agent_mcp_endpoint_unavailable()}</p>
				{:else}
					<p class="text-base-content/75">{live ? m.agent_live_mcp_disabled() : m.agent_dev_mcp_disabled()}</p>
				{/if}
			</div>
			{#if endpoint || !live}
				<div class="flex flex-wrap items-end gap-2">
					{#if endpoint && !live}
						<label class="fieldset p-0">
							<span class="fieldset-legend">{m.agent_mcp_transport()}</span>
							<select class="select select-sm w-auto" value={useHTTP ? 'http' : 'stdio'}
								onchange={(e) => { transport = e.currentTarget.value === 'stdio' ? 'stdio' : 'http'; clipboard = ''; }}>
								<option value="http">{m.agent_mcp_http()}</option>
								<option value="stdio">{m.agent_mcp_stdio()}</option>
							</select>
						</label>
					{/if}
					<label class="fieldset p-0">
						<span class="fieldset-legend">{m.agent_mcp_client()}</span>
						<select class="select select-sm w-auto" bind:value={client} onchange={() => clipboard = ''}>
							{#each mcpClients as entry (entry.id)}
								<option value={entry.id}>{entry.name}</option>
							{/each}
						</select>
					</label>
					<button type="button" class="btn btn-outline btn-sm" onclick={(e) => copy(e.currentTarget)}>
						<Icon name="doc-copy" class="size-4" />{m.copy()}
					</button>
				</div>
				<label class="block">
					<span class="mb-1 block text-sm font-medium">{mcpClients.find((entry) => entry.id === client)?.file}</span>
					<textarea bind:this={configField} class="textarea block min-h-32 w-full resize-y bg-base-200 font-mono text-xs"
						value={snippet} readonly spellcheck="false"></textarea>
				</label>
				<p role="status" class="text-sm">{clipboard}</p>
				{#if useHTTP && settings.mcp.auth === 'account_jwt'}
					<p class="wrap-anywhere text-sm text-base-content/75">{m.agent_mcp_jwt_help()}</p>
				{:else if useHTTP && settings.mcp.auth === 'basic'}
					<p class="wrap-anywhere text-sm text-base-content/75">{m.agent_mcp_basic_help()}</p>
				{:else if !useHTTP}
					<p class="text-sm text-base-content/75">{m.agent_mcp_stdio_help()}</p>
				{/if}
			{/if}
		</section>

		<section aria-labelledby="agent-tools" class="space-y-3 border-t border-base-300 pt-4">
			<h2 id="agent-tools" class="font-semibold">{m.agent_tools_heading()}</h2>
			{#if settings.level}
				<p class="text-sm">{m.agent_tools_level()} · <code>{settings.level}</code></p>
			{/if}
			{#if settings.tools.length}
				{#if !live}<p class="text-sm text-base-content/75">{m.agent_dev_level_help()}</p>{/if}
				<ul class="grid grid-cols-1 gap-x-6 sm:grid-cols-2">
					{#each settings.tools as tool (tool.name)}
						<li class="flex items-baseline justify-between gap-2 border-b border-base-200 py-2 text-xs">
							<code class="min-w-0 wrap-anywhere">{tool.name}</code>
							<code class="shrink-0 text-base-content/75">{tool.level}</code>
						</li>
					{/each}
				</ul>
				{#if live}<p class="text-sm text-base-content/75">{m.agent_live_permissions_help()}</p>{/if}
			{:else}
				<p class="text-sm text-base-content/75">{m.agent_tools_empty()}</p>
			{/if}
		</section>
	{/if}
</div>
