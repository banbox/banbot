<script lang="ts">
	import { onMount, tick } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import * as m from '../paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { agentStatus, chat, confirm, type ChatMessage, type PageContext } from './api';
	import type { AgentEvent, AgentResult } from './stream';

	let { live, scope, account = '', context, close }: {
		live: boolean;
		scope: string;
		account?: string;
		context: PageContext;
		close: () => void;
	} = $props();

	type ToolEvent = AgentEvent & { state?: 'pending' | 'sent' | 'discarded' };
	type Entry = { message: ChatMessage } | { tool: ToolEvent };
	let entries = $state<Entry[]>([]);
	let draft = $state('');
	let status = $state('loading');
	let shareTradingData = $state<boolean>();
	let failure = $state('');
	let running = $state(false);
	let confirming = $state(false);
	let log = $state<HTMLDivElement>();
	let composer = $state<HTMLTextAreaElement>();
	let heading = $state<HTMLHeadingElement>();
	let request: AbortController | undefined;
	let mounted = false;

	const storageKey = () => shareTradingData === undefined ? undefined
		: (shareTradingData ? 'banbot.agent.v1/' : 'banbot.agent.private.v1/') + scope;
	function history() {
		const messages = entries.flatMap((entry) => 'message' in entry && entry.message.content.trim()
			? [{ ...entry.message, content: entry.message.content.slice(0, 4000) }]
			: []).slice(-24);
		const encoder = new TextEncoder();
		while (messages.length > 1 && encoder.encode(JSON.stringify(messages)).length > 96 * 1024) {
			messages.shift();
		}
		return messages;
	}

	function persist() {
		try {
			const key = storageKey();
			if (key) localStorage.setItem(key, JSON.stringify(history()));
		} catch {
			// The conversation still works when browser storage is unavailable.
		}
	}

	function reset() {
		entries = [];
		failure = '';
		persist();
		composer?.focus();
	}

	async function refreshStatus() {
		status = 'loading';
		const next = await agentStatus(live);
		if (!mounted) return;
		if (!next.status && shareTradingData !== next.shareTradingData) {
			shareTradingData = next.shareTradingData;
			entries = [];
			try {
				const stored = JSON.parse(localStorage.getItem(storageKey()!) || '[]');
				if (Array.isArray(stored)) {
					entries = stored.slice(-24).flatMap((message) => {
						if ((message?.role === 'user' || message?.role === 'assistant') && typeof message.content === 'string') {
							return [{ message }];
						}
						return [];
					});
				}
			} catch {
				// Invalid or unavailable storage starts an empty conversation.
			}
		}
		status = next.status;
		void scroll();
	}

	onMount(() => {
		mounted = true;
		heading?.focus();
		void refreshStatus();
		void scroll();
		return () => {
			if (request) persist();
			mounted = false;
			request?.abort();
		};
	});

	async function scroll() {
		await tick();
		if (log) log.scrollTop = log.scrollHeight;
	}

	async function send(event: SubmitEvent) {
		event.preventDefault();
		if (running || confirming || status || !draft.trim()) return;
		entries.push({ message: { role: 'user', content: draft.trim() } });
		draft = '';
		failure = '';
		running = true;
		const controller = new AbortController();
		request = controller;
		persist();
		try {
			await chat(live, history(), context, shareTradingData === true, controller.signal, (event) => {
				if (controller.signal.aborted) return;
				if (event.type === 'text' && event.text) {
					const last = entries.at(-1);
					if (last && 'message' in last && last.message.role === 'assistant') {
						last.message.content += event.text;
					} else {
						entries.push({ message: { role: 'assistant', content: event.text } });
					}
				} else if (event.type === 'tool_call') {
					entries.push({ tool: event });
				} else if (event.type === 'tool_result') {
					const matching = entries.findLast((entry) => 'tool' in entry && entry.tool.id === event.id);
					if (matching && 'tool' in matching) matching.tool = event;
				} else if (event.type === 'error') {
					failure = event.code || 'chat_failed';
				} else if (event.type === 'status') {
					status = event.code || 'chat_failed';
				}
				void scroll();
			});
		} catch (error) {
			if (!controller.signal.aborted) {
				failure = error instanceof Error ? error.message : 'chat_failed';
				if (failure === 'sharing_policy_changed') {
					const last = entries.pop();
					if (last && 'message' in last) draft = last.message.content;
					persist();
					await refreshStatus();
				}
			}
		} finally {
			running = false;
			request = undefined;
			if (mounted) {
				persist();
				await tick();
				if (document.activeElement === document.body) composer?.focus();
			}
		}
	}

	async function approve(event: MouseEvent, tool: ToolEvent) {
		if (!event.isTrusted || !live || !tool.token || !account || tool.account !== account || tool.state || running || confirming) return;
		confirming = true;
		tool.state = 'pending';
		failure = '';
		try {
			const result = await confirm(tool.token);
			entries.push({ tool: { type: 'tool_result', name: tool.name, result } });
		} catch {
			failure = 'confirmation_unavailable';
		} finally {
			tool.state = 'sent';
			confirming = false;
			void scroll();
		}
	}

	function positiveID(value: unknown): string {
		return (typeof value === 'number' || typeof value === 'string') && /^[1-9]\d*$/.test(String(value))
			? String(value) : '';
	}

	function references(tool: ToolEvent) {
		const result: AgentResult | undefined = tool.result;
		if (!result || result.error) return [];
		const task = positiveID(result.source?.task_id);
		if (!live && task && tool.name) {
			const mode = (result.data as { mode?: string } | null)?.mode;
			const path = tool.name.includes('optimize') || mode === 'optimize'
				? '/optimize?id=' : tool.name.includes('backtest') || mode === 'backtest'
					? '/backtest/item?id=' : tool.name === 'submit_data_download' || mode === 'data_download'
						? '/data/download?id=' : '';
			if (path) return [{ label: m.agent_task_ref({ id: task }), href: localizeHref(path + task) }];
		}
		if (!live) return [];
		const data = result.data as { order_id?: unknown; data?: { id?: unknown }[] } | null;
		const orders = data?.data || [];
		const ids = [...new Set([positiveID(data?.order_id), ...(Array.isArray(orders) && tool.name === 'list_orders'
			? orders.slice(0, 12).map((order) => positiveID(order?.id)) : [])].filter(Boolean))];
		return ids.map((id) => ({ label: m.agent_order_ref({ id }), href: localizeHref('/dash/order?order_id=' + id) }));
	}

	function label(code: string) {
		switch (code) {
			case 'model_unconfigured': return m.agent_model_unconfigured();
			case 'access_disabled': return m.agent_access_disabled();
			case 'confirmation_unavailable': return m.agent_confirmation_unavailable();
			case 'timeout': return m.agent_timeout();
			case 'busy': return m.agent_busy();
			case 'step_limit': return m.agent_step_limit();
			case 'sharing_policy_changed': return m.wp15_agent_policy_changed();
			default: return m.agent_error();
		}
	}
</script>

<aside id="agent-panel" aria-labelledby="agent-title"
	class="flex h-[min(75dvh,38rem)] w-full shrink-0 flex-col border-b border-base-300 bg-base-100 lg:sticky lg:top-0 lg:h-[calc(100dvh-3.5rem)] lg:w-92 lg:border-b-0 lg:border-l xl:w-104"
	onkeydown={(event) => { if (event.key === 'Escape') close(); }}>
	<header class="flex items-center gap-2 border-b border-base-300 px-4 py-2">
		<h2 id="agent-title" class="min-w-0 flex-1 text-sm font-semibold" tabindex="-1" bind:this={heading}>{m.agent_title()}</h2>
		<a href={localizeHref(live ? '/dash/agent' : '/agent')} class="btn btn-ghost btn-square btn-sm"
			title={m.agent_settings_title()} aria-label={m.agent_settings_title()} onclick={close}>
			<Icon name="setting" class="size-4" />
		</a>
		<button type="button" title={m.agent_new_chat()} aria-label={m.agent_new_chat()} class="btn btn-ghost btn-square btn-sm"
			onclick={reset} disabled={!entries.length || running || confirming}><Icon name="plus" class="size-4" /></button>
		<button type="button" title={m.agent_close()} aria-label={m.agent_close()} class="btn btn-ghost btn-square btn-sm"
			onclick={close}><Icon name="x" class="size-4" /></button>
	</header>
	{#if !status && shareTradingData !== undefined}
		<p class="border-b border-base-200 px-4 py-2 text-xs text-base-content/75">
			{shareTradingData ? m.wp15_agent_sharing_on() : m.wp15_agent_sharing_off()}
		</p>
	{/if}
	{#if account || context.task_id || context.symbol}
		<div class="flex flex-wrap gap-x-2 gap-y-1 border-b border-base-200 px-4 py-2 text-xs text-base-content/75">
			{#if account}<span class="wrap-anywhere">{account}</span>{/if}
			{#if context.task_id}<span>{m.agent_task_ref({ id: String(context.task_id) })}</span>{/if}
			{#if context.symbol}<span class="wrap-anywhere">{context.symbol} {context.timeframe || ''}</span>{/if}
		</div>
	{/if}
	<div class="min-h-0 flex-1 space-y-3 overflow-auto p-4 text-sm" role="log" aria-label={m.agent_title()}
		aria-live={running ? 'off' : 'polite'} bind:this={log}>
		{#if status === 'loading'}
			<p role="status">{m.agent_loading()}</p>
		{:else if status}
			<p role="status" class="wrap-anywhere">{label(status)}</p>
			<button type="button" class="btn btn-sm mt-2" onclick={refreshStatus}>{m.agent_retry()}</button>
		{/if}
		{#each entries as entry}
			{#if 'message' in entry}
				<p class="whitespace-pre-wrap wrap-anywhere px-3 py-2 {entry.message.role === 'user' ? 'ml-6 rounded-lg bg-base-200' : 'mr-3'}">
					<span class="sr-only">{entry.message.role === 'user' ? m.agent_you() : m.agent_title()}</span>
					{entry.message.content}
				</p>
			{:else}
				{@const tool = entry.tool}
				<div class="rounded-lg border border-base-300 px-3 py-2">
					{#if tool.result}
						<details open={!!tool.token && !tool.state}>
							<summary class="cursor-pointer wrap-anywhere font-medium">{tool.name}</summary>
							<pre class="mt-2 max-h-48 overflow-auto whitespace-pre-wrap wrap-anywhere text-xs">{JSON.stringify(tool.result, null, 2)}</pre>
						</details>
						{#each references(tool) as ref (ref.href)}
							<a class="link link-primary mt-1 mr-2 inline-block" href={ref.href}
								data-sveltekit-reload={!!context.task_id && ref.href.includes('/backtest/item?')}>{ref.label}</a>
						{/each}
					{:else}
						<span class="wrap-anywhere">{tool.name} · {m.agent_loading()}</span>
					{/if}
					{#if tool.token && !tool.state}
						<p class="my-2 text-xs">{m.agent_preview({ account: tool.account || account })}</p>
						<div class="flex flex-wrap gap-2">
							<button type="button" class="btn btn-warning btn-sm" disabled={confirming || running}
								onclick={(event) => approve(event, tool)}>{m.agent_confirm()}</button>
							<button type="button" class="btn btn-ghost btn-sm" onclick={() => (tool.state = 'discarded')}>{m.agent_discard()}</button>
						</div>
					{:else if tool.state}
						<p class="mt-2 text-xs">{tool.state === 'discarded' ? m.agent_discarded() : tool.state === 'pending' ? m.agent_loading() : m.agent_submitted()}</p>
					{/if}
				</div>
			{/if}
		{/each}
	</div>
	{#if failure}<p role="alert" class="border-t border-base-200 px-4 py-2 text-sm text-error">{label(failure)}</p>{/if}
	<form class="grid gap-2 border-t border-base-300 p-3" onsubmit={send}>
		<textarea bind:this={composer} bind:value={draft} maxlength="4000" rows="2" disabled={!!status}
			class="textarea w-full resize-y text-sm" aria-label={m.agent_prompt()} placeholder={m.agent_prompt()}></textarea>
		<div class="flex justify-end">
			{#if running}
				<button type="button" class="btn btn-sm" onclick={() => request?.abort()}>{m.agent_stop()}</button>
			{:else}
				<button type="submit" class="btn btn-primary btn-sm" disabled={!!status || !draft.trim() || confirming}>{m.agent_send()}</button>
			{/if}
		</div>
	</form>
</aside>
