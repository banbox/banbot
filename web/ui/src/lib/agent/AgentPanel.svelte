<script lang="ts">
	import { onMount, tick, untrack } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import * as m from '../paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { isApprovalID } from '$lib/dash/approval-id';
	import { refreshApprovals } from '$lib/dash/approvals';
	import { agentStatus, chat, reportUIResult, type ChatMessage, type PageContext } from './api';
	import ResultView from './ResultView.svelte';
	import { parseResultView } from './result';
	import { goto } from '$app/navigation';
	import { registerUIHandler, runUICmd, type UIOutcome } from './uibus';
	import { getAccApi } from '$lib/netio';
	import { agentAsk } from './ask';
	import { suggestionKeys } from './suggest';
	import { describeTool, isKillSwitchResult, type ToolInfo } from './humanize';
	import { resolveUIRoute } from './uiroutes';
	import type { AgentEvent, AgentResult } from './stream';

	let {
		live,
		scope,
		account = '',
		context,
		close
	}: {
		live: boolean;
		scope: string;
		account?: string;
		context: PageContext;
		close: () => void;
	} = $props();

	type UIEntry = {
		id: string;
		op: string;
		args: Record<string, unknown>;
		outcome?: UIOutcome;
		state: 'done' | 'undone';
		busy?: boolean;
	};
	type Entry = { message: ChatMessage } | { tool: AgentEvent } | { ui: UIEntry };
	let entries = $state<Entry[]>([]);
	let draft = $state('');
	let status = $state('loading');
	let shareTradingData = $state<boolean>();
	let failure = $state('');
	let killed = $state(false);
	let running = $state(false);
	let log = $state<HTMLDivElement>();
	let composer = $state<HTMLTextAreaElement>();
	let heading = $state<HTMLHeadingElement>();
	let request: AbortController | undefined;
	let mounted = false;

	const text = (key: string) =>
		(m as unknown as Record<string, (() => string) | undefined>)[key]?.() ?? '';
	const suggestions = $derived(suggestionKeys(context.page, live));

	// Live only: the kill switch stops every write by the assistant. Shown at the top while it is on.
	async function refreshKill() {
		if (!live) return;
		const rsp = await getAccApi('/kill_switch');
		if (mounted && rsp.code === 200) killed = rsp.on === true;
	}

	const storageKey = () =>
		shareTradingData === undefined
			? undefined
			: (shareTradingData ? 'banbot.agent.v1/' : 'banbot.agent.private.v1/') + scope;
	function history() {
		const messages = entries
			.flatMap((entry) =>
				'message' in entry && entry.message.content.trim()
					? [{ ...entry.message, content: entry.message.content.slice(0, 4000) }]
					: []
			)
			.slice(-24);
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
						if (
							(message?.role === 'user' || message?.role === 'assistant') &&
							typeof message.content === 'string'
						) {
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
		void refreshKill();
		void scroll();
		// Display-only navigation. Route names come from a fixed table, so the
		// assistant cannot reach any other URL or submit anything by opening a page.
		const offPages = registerUIHandler({
			ops: ['openPage', 'openTaskPanel'],
			run: async (op, args) => {
				const target =
					op === 'openTaskPanel' ? '/tasks' : resolveUIRoute(args.route, args.id, live);
				if (!target) return { applied: false, reason: 'invalid_args' };
				await goto(localizeHref(target));
				return { applied: true, undo: () => window.history.back() };
			}
		});
		return () => {
			offPages();
			if (request) persist();
			mounted = false;
			request?.abort();
		};
	});

	async function scroll() {
		await tick();
		if (log) log.scrollTop = log.scrollHeight;
	}

	function send(event: SubmitEvent) {
		event.preventDefault();
		void submit(draft);
	}

	// A question handed over by the palette or a page: send it once the assistant is ready.
	$effect(() => {
		const ask = $agentAsk;
		if (!ask || status === 'loading') return;
		untrack(() => {
			agentAsk.set(undefined);
			if (status || running) {
				draft = ask.text;
				composer?.focus();
			} else void submit(ask.text);
		});
	});

	async function submit(raw: string) {
		const question = raw.trim();
		if (running || status || !question) return;
		entries.push({ message: { role: 'user', content: question } });
		draft = '';
		failure = '';
		running = true;
		const controller = new AbortController();
		request = controller;
		persist();
		try {
			await chat(
				live,
				history(),
				context,
				shareTradingData === true,
				controller.signal,
				(event) => {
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
						const matching = entries.findLast(
							(entry) => 'tool' in entry && entry.tool.id === event.id
						);
						if (matching && 'tool' in matching) matching.tool = event;
						else entries.push({ tool: event });
						if (live && approvalID(event)) void refreshApprovals();
						if (isKillSwitchResult(event.result)) killed = true;
						else if (live && describeTool(event.name).write) void refreshKill();
					} else if (event.type === 'ui_cmd' && event.id && event.op) {
						// Display commands from the assistant; the outcome answers the waiting tool call.
						const { id, op, args } = event;
						entries.push({ ui: { id, op, args: args ?? {}, state: 'done' } });
						const slot = entries.at(-1) as { ui: UIEntry };
						void runUICmd({ id, op, args }, { live }).then((outcome) => {
							slot.ui.outcome = outcome;
							return reportUIResult(live, id, outcome);
						});
					} else if (event.type === 'error') {
						failure = event.code || 'chat_failed';
					} else if (event.type === 'status') {
						status = event.code || 'chat_failed';
					}
					void scroll();
				}
			);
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

	const FORMS: Record<string, string> = {
		optimize: 'agent_ui_form_optimize',
		deploy: 'agent_ui_form_deploy',
		data_download: 'agent_ui_form_data_download',
		backtest_new: 'agent_ui_form_backtest_new',
		factor: 'agent_ui_form_factor'
	};

	function toolText(tool: AgentEvent, info: ToolInfo) {
		if (!tool.result) return text(`agent_tg_${info.group}_run`);
		if (isKillSwitchResult(tool.result)) return m.agent_tool_blocked();
		return tool.result.error ? m.agent_tool_error_line() : text(`agent_tg_${info.group}_done`);
	}

	function uiText(ui: UIEntry) {
		const args = ui.args;
		if (!ui.outcome) return m.agent_tool_running();
		if (!ui.outcome.applied) {
			const reason = ui.outcome.reason ?? '';
			return m.agent_ui_failed({
				reason: text('agent_ui_reason_' + reason) || m.agent_ui_reason_other()
			});
		}
		if (ui.op === 'openPage' || ui.op === 'openTaskPanel') {
			return m.agent_ui_page({ page: String(args.route ?? 'tasks').replaceAll('_', ' ') });
		}
		if (ui.op === 'prefillForm')
			return m.agent_ui_prefill({
				form: text(FORMS[String(args.form)] ?? '') || String(args.form ?? '')
			});
		if (ui.op === 'focusItem')
			return m.agent_ui_focus({ kind: String(args.kind ?? ''), id: String(args.id ?? '') });
		return m.agent_ui_chart();
	}

	async function undoUI(ui: UIEntry) {
		if (!ui.outcome?.undo || ui.busy) return;
		ui.busy = true;
		try {
			await ui.outcome.undo();
			ui.state = 'undone';
		} finally {
			ui.busy = false;
		}
	}

	async function redoUI(ui: UIEntry) {
		if (ui.busy) return;
		ui.busy = true;
		try {
			const outcome = await runUICmd({ id: 'local', op: ui.op, args: ui.args }, { live });
			ui.outcome = outcome;
			ui.state = outcome.applied ? 'done' : 'undone';
		} finally {
			ui.busy = false;
		}
	}

	function approvalID(tool: AgentEvent) {
		const data = tool.result?.data as {
			approval_id?: unknown;
			confirmation_required?: unknown;
		} | null;
		return !tool.result?.error &&
			data?.confirmation_required === true &&
			isApprovalID(data.approval_id)
			? data.approval_id
			: undefined;
	}

	function positiveID(value: unknown): string {
		return (typeof value === 'number' || typeof value === 'string') &&
			/^[1-9]\d*$/.test(String(value))
			? String(value)
			: '';
	}

	function references(tool: AgentEvent) {
		const result: AgentResult | undefined = tool.result;
		if (!result || result.error) return [];
		const task = positiveID(result.source?.task_id);
		if (!live && task && tool.name) {
			const mode = (result.data as { mode?: string } | null)?.mode;
			const path =
				tool.name.includes('optimize') || mode === 'optimize'
					? '/optimize?id='
					: tool.name.includes('backtest') || mode === 'backtest'
						? '/backtest/item?id='
						: tool.name === 'submit_data_download' || mode === 'data_download'
							? '/data/download?id='
							: '';
			if (path) return [{ label: m.agent_task_ref({ id: task }), href: localizeHref(path + task) }];
		}
		if (!live) return [];
		const approval = approvalID(tool);
		if (approval)
			return [
				{ label: m.approvals_review(), href: localizeHref('/dash/approvals?id=' + approval) }
			];
		const data = result.data as { order_id?: unknown; data?: { id?: unknown }[] } | null;
		const orders = data?.data || [];
		const ids = [
			...new Set(
				[
					positiveID(data?.order_id),
					...(Array.isArray(orders) && tool.name === 'list_orders'
						? orders.slice(0, 12).map((order) => positiveID(order?.id))
						: [])
				].filter(Boolean)
			)
		];
		return ids.map((id) => ({
			label: m.agent_order_ref({ id }),
			href: localizeHref('/dash/order?order_id=' + id)
		}));
	}

	function label(code: string) {
		switch (code) {
			case 'model_unconfigured':
				return m.agent_model_unconfigured();
			case 'access_disabled':
				return m.agent_access_disabled();
			case 'timeout':
				return m.agent_timeout();
			case 'busy':
				return m.agent_busy();
			case 'step_limit':
				return m.agent_step_limit();
			case 'sharing_policy_changed':
				return m.wp15_agent_policy_changed();
			default:
				return m.agent_error();
		}
	}
</script>

<aside
	id="agent-panel"
	aria-labelledby="agent-title"
	class="flex h-[min(75dvh,38rem)] w-full shrink-0 flex-col border-b border-base-300 bg-base-100 lg:sticky lg:top-[var(--bb-topbar-h)] lg:h-[calc(100dvh-var(--bb-topbar-h))] lg:w-92 lg:border-b-0 lg:border-l xl:w-104"
	onkeydown={(event) => {
		if (event.key === 'Escape') close();
	}}
>
	<header class="flex h-10 shrink-0 items-center gap-1 border-b border-base-300 pr-1 pl-3">
		<h2
			id="agent-title"
			class="min-w-0 flex-1 truncate text-sm font-semibold"
			tabindex="-1"
			bind:this={heading}
		>
			{m.agent_title()}
		</h2>
		<a
			href={localizeHref(live ? '/dash/agent' : '/agent')}
			class="btn btn-ghost btn-square btn-sm"
			title={m.agent_settings_title()}
			aria-label={m.agent_settings_title()}
			onclick={close}
		>
			<Icon name="setting" class="size-4" />
		</a>
		<button
			type="button"
			title={m.agent_new_chat()}
			aria-label={m.agent_new_chat()}
			class="btn btn-ghost btn-square btn-sm"
			onclick={reset}
			disabled={!entries.length || running}><Icon name="plus" class="size-4" /></button
		>
		<button
			type="button"
			title={m.agent_close()}
			aria-label={m.agent_close()}
			class="btn btn-ghost btn-square btn-sm"
			onclick={close}><Icon name="x" class="size-4" /></button
		>
	</header>
	{#if killed}
		<p
			role="alert"
			class="flex shrink-0 flex-wrap items-center gap-x-2 gap-y-1 border-b border-error px-3 py-2 text-[0.8125rem]"
		>
			<Icon name="alert" class="size-4 shrink-0 text-error" />
			<span class="min-w-0 flex-1">{m.agent_kill_banner()}</span>
			<a class="link link-primary" href={localizeHref('/dash/ai/safety')} onclick={close}
				>{m.agent_kill_open()}</a
			>
		</p>
	{/if}
	{#if account || context.task_id || context.symbol || (!status && shareTradingData !== undefined)}
		<div class="shrink-0 space-y-1 border-b border-base-300 bg-base-200 px-3 py-2 text-xs">
			{#if account || context.task_id || context.symbol}
				<div class="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
					<span class="bb-subtle">{m.agent_context()}</span>
					{#if account}<span class="wrap-anywhere font-medium">{account}</span>{/if}
					{#if context.task_id}<span class="font-medium"
							>{m.agent_task_ref({ id: String(context.task_id) })}</span
						>{/if}
					{#if context.symbol}<span class="wrap-anywhere font-medium"
							>{context.symbol} {context.timeframe || ''}</span
						>{/if}
				</div>
			{/if}
			{#if !status && shareTradingData !== undefined}
				<p class="flex items-start gap-1.5 bb-muted">
					<Icon
						name="shield"
						class="mt-px size-3.5 shrink-0 {shareTradingData ? 'text-warning' : ''}"
					/>
					<span class="min-w-0"
						>{shareTradingData ? m.wp15_agent_sharing_on() : m.wp15_agent_sharing_off()}</span
					>
				</p>
			{/if}
		</div>
	{/if}
	<div
		class="min-h-0 flex-1 space-y-3 overflow-auto overscroll-contain px-3 py-3 text-sm"
		role="log"
		aria-label={m.agent_title()}
		aria-live={running ? 'off' : 'polite'}
		bind:this={log}
	>
		{#if status === 'loading'}
			<p role="status" class="flex items-center gap-2 text-[0.8125rem] bb-muted">
				<span class="loading loading-spinner loading-xs" aria-hidden="true"
				></span>{m.agent_loading()}
			</p>
		{:else if status}
			<div class="space-y-2">
				<p role="status" class="flex items-start gap-1.5 wrap-anywhere text-[0.8125rem]">
					<Icon name="alert" class="mt-0.5 size-4 shrink-0 text-warning" /><span class="min-w-0"
						>{label(status)}</span
					>
				</p>
				<button type="button" class="btn btn-sm" onclick={refreshStatus}>
					<Icon name="refresh" class="size-4" />{m.agent_retry()}
				</button>
			</div>
		{:else if !entries.length}
			<div class="px-2 pt-8 text-center">
				<p class="text-sm font-semibold">{m.agent_empty_title()}</p>
				<p class="mx-auto mt-1 max-w-[36ch] text-[0.8125rem] bb-muted">{m.agent_empty_desc()}</p>
			</div>
			<div class="pt-2">
				<p class="bb-subtle mb-1 text-xs">{m.sg_title()}</p>
				<ul class="divide-y divide-base-300 rounded-md border border-base-300">
					{#each suggestions as key (key)}
						<li>
							<button
								type="button"
								class="agent-suggest flex min-h-9 w-full items-center gap-2 px-2.5 py-1.5 text-left text-[0.8125rem]"
								onclick={() => void submit(text('sg_' + key))}
							>
								<span class="min-w-0 flex-1 wrap-anywhere">{text('sg_' + key)}</span>
								<Icon name="arrow-right" class="size-3.5 shrink-0 bb-subtle" />
							</button>
						</li>
					{/each}
				</ul>
			</div>
		{/if}
		{#each entries as entry, _i (_i)}
			{#if 'message' in entry}
				{#if entry.message.role === 'user'}
					<!-- pre-wrap 会保留模板里的换行与缩进，标签之间不能留空白 -->
					<p
						class="agent-user w-fit max-w-[85%] whitespace-pre-wrap wrap-anywhere rounded-md bg-base-200 px-3 py-2"
					>
						<span class="sr-only">{m.agent_you()}: </span>{entry.message.content}
					</p>
				{:else}
					<p class="whitespace-pre-wrap wrap-anywhere leading-relaxed">
						<span class="sr-only">{m.agent_title()}: </span>{entry.message.content}
					</p>
				{/if}
			{:else if 'ui' in entry}
				{@const ui = entry.ui}
				<p class="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-xs bb-muted" role="status">
					<Icon
						name={ui.outcome && !ui.outcome.applied ? 'alert' : 'check'}
						class="size-3.5 shrink-0 {ui.outcome && !ui.outcome.applied ? 'text-warning' : ''}"
					/>
					<span class="min-w-0 wrap-anywhere"
						>{ui.state === 'undone' && ui.outcome?.applied !== false
							? m.agent_ui_undone()
							: uiText(ui)}</span
					>
					{#if ui.outcome?.applied && ui.state === 'done' && ui.outcome.undo}
						<button
							type="button"
							class="btn btn-ghost btn-xs"
							disabled={ui.busy}
							onclick={() => undoUI(ui)}
						>
							{ui.op === 'openPage' ? m.agent_ui_back() : m.agent_ui_undo()}</button
						>
					{:else if ui.state === 'undone'}
						<button
							type="button"
							class="btn btn-ghost btn-xs"
							disabled={ui.busy}
							onclick={() => redoUI(ui)}>{m.agent_ui_redo()}</button
						>
					{/if}
				</p>
			{:else}
				{@const tool = entry.tool}
				{@const info = describeTool(tool.name)}
				{@const approval = live ? approvalID(tool) : undefined}
				{@const blocked = isKillSwitchResult(tool.result)}
				<div
					class="rounded-md border text-[0.8125rem] {info.write && !blocked
						? 'border-warning'
						: 'border-base-300'}"
				>
					<div class="flex min-h-8 items-center gap-2 px-2.5 py-1.5">
						{#if !tool.result}
							<span class="loading loading-spinner loading-xs shrink-0" aria-hidden="true"></span>
						{:else if tool.result.error}
							<Icon
								name="alert"
								class="size-4 shrink-0 {blocked ? 'text-error' : 'text-warning'}"
							/>
						{:else}
							<Icon name="check" class="size-4 shrink-0 bb-subtle" />
						{/if}
						<span class="min-w-0 flex-1 wrap-anywhere {tool.result ? '' : 'bb-muted'}"
							>{toolText(tool, info)}</span
						>
						{#if info.write && !blocked}
							<span class="badge badge-soft badge-warning badge-sm shrink-0"
								>{info.trading ? m.agent_tool_trading() : m.agent_tool_write()}</span
							>
						{/if}
						{#if approval}<span class="badge badge-soft badge-warning badge-sm shrink-0"
								>{m.agent_needs_approval()}</span
							>{/if}
					</div>
					{#if tool.result}
						{#if approval}<p class="px-2.5 pb-1.5 text-xs">{m.agent_approval_submitted()}</p>{/if}
						{@const view = tool.result.error ? undefined : parseResultView(tool.result.data)}
						{#if view}<ResultView {view} {live} />{/if}
						{@const refs = references(tool)}
						{#if refs.length}
							<div
								class="flex flex-wrap items-center gap-x-3 gap-y-1 border-t border-base-300 px-2.5 py-1.5"
							>
								{#each refs as ref (ref.href)}
									<a
										class={approval ? 'btn btn-sm btn-primary' : 'link link-primary'}
										href={ref.href}
										data-sveltekit-reload={!!context.task_id &&
											ref.href.includes('/backtest/item?')}
									>
										{#if approval}<Icon
												name="clipboard-check"
												class="size-4"
											/>{m.agent_approve_go()}{:else}{ref.label}{/if}</a
									>
								{/each}
							</div>
						{/if}
						<details class="agent-tool border-t border-base-300">
							<summary
								class="flex min-h-7 cursor-pointer items-center gap-1.5 px-2.5 py-1 text-xs bb-subtle"
							>
								<Icon
									name="chevron-right"
									class="agent-tool-caret size-3 shrink-0"
									lineWidth="2.5"
								/>{m.agent_tool_details()}
							</summary>
							<code class="block px-2.5 pb-1 text-xs wrap-anywhere">{tool.name}</code>
							<pre
								class="max-h-48 overflow-auto whitespace-pre-wrap wrap-anywhere border-t border-base-300 bg-base-200 px-2.5 py-2 text-xs leading-relaxed">{JSON.stringify(
									tool.result,
									null,
									2
								)}</pre>
						</details>
					{/if}
				</div>
			{/if}
		{/each}
	</div>
	{#if failure}
		<p
			role="alert"
			class="flex shrink-0 items-start gap-1.5 border-t border-base-300 px-3 py-2 text-[0.8125rem] text-error"
		>
			<Icon name="alert" class="mt-0.5 size-4 shrink-0" /><span class="min-w-0 wrap-anywhere"
				>{label(failure)}</span
			>
		</p>
	{/if}
	<form class="flex shrink-0 items-end gap-2 border-t border-base-300 p-2" onsubmit={send}>
		<textarea
			bind:this={composer}
			bind:value={draft}
			maxlength="4000"
			rows="2"
			disabled={!!status}
			class="textarea min-h-0 w-full flex-1 resize-none px-2.5 py-1.5 text-sm leading-snug"
			aria-label={m.agent_prompt()}
			placeholder={m.agent_prompt()}
			onkeydown={(event) => {
				if (event.key !== 'Enter' || event.shiftKey || event.isComposing) return;
				event.preventDefault();
				event.currentTarget.form?.requestSubmit();
			}}
		></textarea>
		{#if running}
			<button type="button" class="btn btn-sm" onclick={() => request?.abort()}
				>{m.agent_stop()}</button
			>
		{:else}
			<button type="submit" class="btn btn-primary btn-sm" disabled={!!status || !draft.trim()}
				>{m.agent_send()}</button
			>
		{/if}
	</form>
</aside>

<style>
	/* 用户消息靠右；助手回复与工具结果占满宽度 */
	.agent-user {
		margin-left: auto;
	}
	.agent-suggest {
		transition: background-color 150ms var(--bb-ease);
	}
	.agent-suggest:hover {
		background: var(--bb-hover);
	}
	.agent-suggest:focus-visible {
		outline: 2px solid var(--color-primary);
		outline-offset: -2px;
	}
	.agent-tool > summary {
		list-style: none;
	}
	.agent-tool > summary::-webkit-details-marker {
		display: none;
	}
	.agent-tool[open] :global(.agent-tool-caret) {
		transform: rotate(90deg);
	}
</style>
