<script lang="ts">
	import { onMount } from 'svelte';
	import Icon from '../Icon.svelte';
	import { CopyButton, EmptyState, PageHeader, Tip } from '../ui';
	import { getAccApi, getApi, postAccApi, postApi } from '../netio';
	import * as m from '../paraglide/messages.js';
	import { getLocale, localizeHref } from '../paraglide/runtime';
	import {
		mcpClients,
		mcpEndpoint,
		mcpSnippet,
		type AgentSettings,
		type MCPClient
	} from './settings';

	let { live, botURL }: { live: boolean; botURL?: string } = $props();
	let settings = $state<AgentSettings>();
	let loading = $state(true);
	let loadError = $state('');
	let testing = $state(false);
	let probe = $state<{ ok: boolean; reason: string }>();
	let client = $state<MCPClient>('claude-code');
	let transport = $state<'http' | 'stdio'>();
	let clipboard = $state('');
	let configField = $state<HTMLTextAreaElement>();
	const docs = $derived(`https://docs.banbot.site/${getLocale()}/advanced/mcp.html`);
	const endpoint = $derived(
		settings?.mcp.enabled ? mcpEndpoint(settings.mcp.url, botURL) : undefined
	);
	const useHTTP = $derived(!!endpoint && transport !== 'stdio');
	const snippet = $derived(
		settings ? mcpSnippet(settings, client, useHTTP ? 'http' : 'stdio', botURL) : ''
	);
	// The client picker stays when one client has no snippet for the selected transport.
	const anySnippet = $derived(
		!!settings &&
			mcpClients.some((c) => mcpSnippet(settings!, c.id, useHTTP ? 'http' : 'stdio', botURL))
	);

	onMount(load);

	async function load() {
		loading = true;
		const result = live ? await getAccApi('/agent/settings') : await getApi('/dev/agent/settings');
		if (
			result.code === 200 &&
			typeof result.model_configured === 'boolean' &&
			result.mcp &&
			result.mcp_snippets &&
			Array.isArray(result.tools)
		) {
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
		const result = live
			? await postAccApi('/agent/model_test', null)
			: await postApi('/dev/agent/model_test', null);
		probe =
			result.code === 200
				? { ok: result.ok === true, reason: probeReason(result.reason) }
				: { ok: false, reason: requestError(result.code) };
		testing = false;
	}

	function levelTone(level: string) {
		if (/trade|live|admin|danger/i.test(level)) return 'badge-warning';
		if (/write|operate|control|act/i.test(level)) return 'badge-info';
		return 'badge-ghost';
	}

	function unavailable(reason?: string) {
		if (reason === 'anthropic_chat_unsupported') return m.agt_model_anthropic();
		return reason === 'api_key_missing' ? m.agt_model_no_key() : m.agt_model_invalid();
	}

	function requestError(code: number) {
		if (code === 401 || code === 403) return m.agent_settings_denied();
		if (code === 429) return m.agent_probe_rate_limit();
		return m.agent_settings_request_failed();
	}

	function probeReason(reason: string) {
		switch (reason) {
			case 'model_unconfigured':
				return m.agent_model_unconfigured();
			case 'model_key_missing':
				return m.agent_model_key_missing();
			case 'model_not_found':
				return m.agent_probe_not_found();
			case 'timeout':
				return m.agent_probe_timeout();
			case 'authentication_failed':
				return m.agent_probe_auth_failed();
			case 'rate_limited':
				return m.agent_probe_rate_limit();
			case 'busy':
				return m.agent_busy();
			case 'provider_unavailable':
				return m.agent_probe_unavailable();
			default:
				return m.agent_probe_failed();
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

<div class="bb-page bb-page-narrow">
	<PageHeader title={m.agent_settings_title()}>
		{#snippet actions()}
			<a class="btn btn-sm" href={docs} target="_blank" rel="noreferrer">
				<Icon name="book" class="size-4" />{m.agent_setup_guide()}<Icon
					name="external"
					class="size-3.5 bb-subtle"
				/>
			</a>
		{/snippet}
	</PageHeader>

	{#if loading}
		<p role="status" class="flex items-center gap-2 text-[0.8125rem] bb-muted">
			<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.agent_loading()}
		</p>
	{:else if loadError}
		<EmptyState tone="error" icon="alert" title={loadError}>
			<button type="button" class="btn btn-sm" onclick={load}
				><Icon name="refresh" class="size-4" />{m.agent_retry()}</button
			>
		</EmptyState>
	{:else if settings}
		<section aria-labelledby="agent-model" class="bb-panel">
			<div class="bb-panel-head">
				<h2 id="agent-model" class="bb-panel-title">{m.agent_model_heading()}</h2>
				{#if settings.model_configured}
					<div class="bb-toolbar">
						{#if probe}
							<p
								role="status"
								class="flex items-center gap-1 text-[0.8125rem] {probe.ok
									? 'text-success'
									: 'text-error'}"
							>
								<Icon name={probe.ok ? 'check-circle' : 'alert'} class="size-4 shrink-0" />{probe.ok
									? m.agent_probe_success()
									: probe.reason}
							</p>
						{/if}
						<button type="button" class="btn btn-sm" onclick={testModel} disabled={testing}>
							{#if testing}<span class="loading loading-spinner loading-xs" aria-hidden="true"
								></span>{/if}
							{testing ? m.agent_probe_loading() : m.agent_probe_button()}
						</button>
					</div>
				{/if}
			</div>
			<div class="bb-panel-body space-y-3">
				<dl class="bb-dl">
					<dt>{m.account()}</dt>
					<dd class="font-medium">{settings.account || m.agent_workspace()}</dd>
					<dt>
						{m.status()}{#if settings.model_configured}<Tip text={m.agent_probe_scope()} />{/if}
					</dt>
					<dd>
						<span
							class="badge badge-soft badge-sm {settings.model_configured
								? 'badge-success'
								: 'badge-warning'}"
						>
							{settings.model_configured ? m.agent_model_configured() : m.agent_model_missing()}
						</span>
					</dd>
					<dt>{m.agent_sharing_label()}<Tip text={m.agent_sharing_scope()} /></dt>
					<dd>
						<span
							class="badge badge-soft badge-sm {settings.share_trading_data ? 'badge-warning' : ''}"
						>
							{settings.share_trading_data ? m.agent_setting_on() : m.agent_setting_off()}
						</span>
					</dd>
					<dt>{m.agt_source_sharing()}<Tip text={m.agt_source_sharing_tip()} /></dt>
					<dd>
						<span
							class="badge badge-soft badge-sm {settings.share_strategy_source
								? 'badge-warning'
								: ''}"
						>
							{settings.share_strategy_source ? m.agent_setting_on() : m.agent_setting_off()}
						</span>
					</dd>
					{#if settings.models?.length}
						<dt>{m.agt_models()}</dt>
						<dd>
							<ul class="space-y-1">
								{#each settings.models as item (item.name)}
									<li class="flex flex-wrap items-baseline gap-x-2 wrap-anywhere">
										<code class="text-xs">{item.name}</code>
										{#if item.name === settings.default_model}<span
												class="badge badge-soft badge-xs">{m.agt_model_default()}</span
											>{/if}
										{#if !item.available}<span class="text-xs text-warning"
												>{unavailable(item.reason)}</span
											>{/if}
									</li>
								{/each}
							</ul>
						</dd>
					{/if}
				</dl>
				<div class="max-w-[72ch] space-y-1 text-[0.8125rem] bb-muted">
					<p>
						{settings.share_trading_data ? m.wp15_agent_sharing_on() : m.wp15_agent_sharing_off()}
					</p>
					{#if !settings.model_configured}
						<p class="text-base-content">{m.agent_model_unconfigured()}</p>
					{/if}
				</div>
			</div>
		</section>

		<section aria-labelledby="agent-mcp" class="bb-panel">
			<div class="bb-panel-head">
				<h2 id="agent-mcp" class="bb-panel-title">{m.agent_mcp_heading()}</h2>
			</div>
			<div class="bb-panel-body space-y-3">
				<dl class="bb-dl">
					<dt>{m.agent_mcp_http()}</dt>
					<dd>
						<span class="badge badge-soft badge-sm {settings.mcp.enabled ? 'badge-success' : ''}">
							{settings.mcp.enabled ? m.agent_setting_on() : m.agent_setting_off()}
						</span>
					</dd>
				</dl>
				{#if endpoint}
					<div class="flex items-start gap-2">
						<code
							class="block min-w-0 flex-1 rounded bg-base-200 px-2.5 py-1.5 text-xs wrap-anywhere select-all"
							>{endpoint}</code
						>
						<CopyButton text={endpoint} size="xs" />
					</div>
				{/if}
				{#if !endpoint && settings.mcp.enabled}
					<p class="text-[0.8125rem] text-error">{m.agent_mcp_endpoint_unavailable()}</p>
				{:else if !endpoint}
					<p class="max-w-[72ch] text-[0.8125rem] bb-muted">
						{live ? m.agent_live_mcp_disabled() : m.agent_dev_mcp_disabled()}
					</p>
				{/if}
				{#if live && endpoint}
					<p class="max-w-[72ch] text-[0.8125rem] bb-muted">
						{m.ux7_agent_connect_hint()}
						<a class="link ml-1" href={localizeHref('/dash/ai')}>{m.ai_title()}</a>
					</p>
				{/if}
				{#if anySnippet}
					<div class="space-y-3 border-t border-base-300 pt-3">
						<div class="flex flex-wrap items-end gap-x-3 gap-y-2">
							{#if endpoint && !live}
								<label class="flex flex-col gap-1 text-sm">
									<span class="bb-muted">{m.agent_mcp_transport()}</span>
									<select
										class="select select-sm w-44"
										value={useHTTP ? 'http' : 'stdio'}
										onchange={(e) => {
											transport = e.currentTarget.value === 'stdio' ? 'stdio' : 'http';
											clipboard = '';
										}}
									>
										<option value="http">{m.agent_mcp_http()}</option>
										<option value="stdio">{m.agent_mcp_stdio()}</option>
									</select>
								</label>
							{/if}
							<label class="flex flex-col gap-1 text-sm">
								<span class="bb-muted">{m.agent_mcp_client()}</span>
								<select
									class="select select-sm w-44"
									bind:value={client}
									onchange={() => (clipboard = '')}
								>
									{#each mcpClients as entry (entry.id)}
										<option value={entry.id}>{entry.name}</option>
									{/each}
								</select>
							</label>
							<button
								type="button"
								class="btn btn-sm"
								disabled={!snippet}
								onclick={(e) => copy(e.currentTarget)}
							>
								<Icon name="doc-copy" class="size-4" />{m.copy()}
							</button>
							{#if clipboard}<p role="status" class="pb-1.5 text-[0.8125rem] bb-muted">
									{clipboard}
								</p>{/if}
						</div>
						{#if !snippet}
							<p class="text-[0.8125rem] bb-muted">{m.agt_snippet_unavailable()}</p>
						{/if}
						<label class="block" class:hidden={!snippet}>
							<code class="mb-1 block wrap-anywhere text-xs bb-muted"
								>{mcpClients.find((entry) => entry.id === client)?.file}</code
							>
							<textarea
								bind:this={configField}
								class="textarea block min-h-36 w-full resize-y bg-base-200 font-mono text-xs leading-relaxed"
								value={snippet}
								readonly
								spellcheck="false"
							></textarea>
						</label>
						{#if useHTTP && settings.mcp.auth === 'account_jwt'}
							<p class="max-w-[72ch] wrap-anywhere text-[0.8125rem] bb-muted">
								{m.agent_mcp_jwt_help()}
							</p>
						{:else if useHTTP && settings.mcp.auth === 'basic'}
							<p class="max-w-[72ch] wrap-anywhere text-[0.8125rem] bb-muted">
								{m.agent_mcp_basic_help()}
							</p>
						{:else if !useHTTP}
							<p class="max-w-[72ch] text-[0.8125rem] bb-muted">{m.agent_mcp_stdio_help()}</p>
						{/if}
					</div>
				{/if}
			</div>
		</section>

		<section aria-labelledby="agent-tools" class="bb-panel">
			<div class="bb-panel-head">
				<h2 id="agent-tools" class="bb-panel-title">
					{m.agent_tools_heading()}{#if settings.tools.length}<span
							class="ml-2 font-normal tabular-nums bb-subtle">{settings.tools.length}</span
						>{/if}
				</h2>
				{#if settings.level}
					<p class="text-[0.8125rem] bb-muted">
						{m.agent_tools_level()}
						<code class="ml-1 text-xs text-base-content">{settings.level}</code>
					</p>
				{/if}
			</div>
			{#if settings.tools.length}
				<p class="max-w-[72ch] px-4 pt-3 text-[0.8125rem] bb-muted">
					{live ? m.agent_live_permissions_help() : m.agent_dev_level_help()}
				</p>
				<ul
					class="grid grid-cols-1 gap-x-8 px-4 pt-1 pb-3 sm:grid-cols-2 lg:grid-cols-3 {settings
						.tools.length > 20
						? 'max-h-80 overflow-auto'
						: ''}"
				>
					{#each settings.tools as tool (tool.name)}
						<li
							class="flex items-baseline justify-between gap-3 border-b border-base-300 py-1.5 text-xs"
						>
							<code class="min-w-0 wrap-anywhere">{tool.name}</code>
							<span class="badge badge-soft badge-xs shrink-0 {levelTone(tool.level)}"
								>{tool.level}</span
							>
						</li>
					{/each}
				</ul>
			{:else}
				<EmptyState title={m.agent_tools_empty()} />
			{/if}
		</section>
	{/if}
</div>
