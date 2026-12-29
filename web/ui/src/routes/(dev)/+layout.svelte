<script lang="ts">
	import { trapFocus } from '$lib/ui/a11y';
	import { displayTimezone } from '$lib/stores/timezone';
	import { formatLogTimes } from '$lib/dateutil';
	import * as m from '../../lib/paraglide/messages.js';
	import Icon from '$lib/Icon.svelte';
	import { page } from '$app/state';
	let { children } = $props();
	import { site } from '$lib/stores/site';
	import { dev } from '$app/env';
	import { initWsConn } from '$lib/dev/websocket';
	import { alerts } from '$lib/stores/alerts';
	import { getApi } from '$lib/netio';
	import { deLocalizeHref, getLocale, localizeHref } from '$lib/paraglide/runtime';
	import SetupRequired from '$lib/dev/SetupRequired.svelte';
	import { worksDuringSetup } from '$lib/dev/setup-pages';
	import { clickCompile } from '$lib/dev/common';
	import { onMount, setContext, tick, untrack } from 'svelte';
	import AgentPanel from '$lib/agent/AgentPanel.svelte';
	import { countPending, pendingConfirms } from '$lib/ai/pending';
	import { pollWhileVisible } from '$lib/visible-poll';
	import type { DevListConfirmsOutput } from '$lib/api.gen';
	import { agentAsk } from '$lib/agent/ask';
	import { unreadTracker } from '$lib/agent/unread';
	import { AppShell, CopyButton, ThemeSwitch, type NavGroup } from '$lib/ui';
	import Palette from '../../lib/palette/Palette.svelte';
	import {
		agentContext,
		listSessions,
		pageContext,
		type PageContext,
		type SetAgentContext
	} from '$lib/agent/api';
	import {
		browserTaskStorage,
		rememberOnboardingTask,
		taskAtRoute
	} from '../../lib/dev/onboarding';

	$effect(() => {
		const task = taskAtRoute(page.route.id, page.url.searchParams);
		if (!task) return;
		let active = true;
		untrack(() => {
			const host = $site.apiHost;
			void rememberOnboardingTask(
				getApi,
				browserTaskStorage,
				task,
				() => active && $site.apiHost === host
			);
		});
		return () => {
			active = false;
		};
	});

	let showAgent = $state(false);
	let agentButton = $state<HTMLButtonElement>();
	let selection = $state<Partial<PageContext>>({});
	setContext<SetAgentContext>(agentContext, (value) => {
		selection = value;
	});
	function closeAgent() {
		showAgent = false;
		agentButton?.focus();
	}
	// A question from the palette or a page opens the assistant, which sends it.
	$effect(() => {
		if ($agentAsk) showAgent = true;
	});

	const navGroups: NavGroup[] = $derived([
		{
			label: m.nav_start(),
			items: [{ href: localizeHref('/'), label: m.nav_overview(), icon: 'home' }]
		},
		{
			label: m.nav_research(),
			items: [
				{ href: localizeHref('/strategy'), label: m.strategy(), icon: 'code' },
				{ href: localizeHref('/backtest'), label: m.backtest(), icon: 'trend' },
				{ href: localizeHref('/optimize'), label: m.optimize(), icon: 'sliders' },
				{ href: localizeHref('/factor'), label: m.u5_factor_nav(), icon: 'flask' },
				{ href: localizeHref('/script'), label: m.sc_nav(), icon: 'terminal' }
			]
		},
		{
			label: m.nav_data(),
			items: [
				{ href: localizeHref('/data'), label: m.nav_market_data(), icon: 'candles' },
				{ href: localizeHref('/data/series'), label: m.palette_series(), icon: 'table' },
				{ href: localizeHref('/data/diagnostics'), label: m.u4_diagnostics_nav(), icon: 'pulse' },
				{ href: localizeHref('/kline'), label: m.kline(), icon: 'chart-bar' }
			]
		},
		{
			label: m.nav_run(),
			items: [
				{ href: localizeHref('/trade'), label: m.deploy_title(), icon: 'play' },
				{ href: localizeHref('/tasks'), label: m.task_center(), icon: 'number-list' },
				{ href: localizeHref('/bots'), label: m.lb_nav_bots(), icon: 'cpu' }
			]
		},
		{
			label: m.nav_system(),
			items: [
				{ href: localizeHref('/setting'), label: m.setting(), icon: 'setting' },
				{ href: localizeHref('/agent'), label: m.agent_settings_title(), icon: 'academic' },
				{
					href: localizeHref('/ai'),
					label: m.ai_title(),
					icon: 'link',
					badge: $pendingConfirms
				},
				{
					href: `https://docs.banbot.site/${getLocale()}/`,
					label: m.document(),
					icon: 'book',
					external: true
				}
			]
		}
	]);

	site.update((s) => {
		if (dev) {
			s.apiHost = 'http://localhost:8000';
		}
		s.apiReady = true;
		return s;
	});

	let setup = $state<'checking' | 'required' | 'done'>('checking');
	const usable = $derived(worksDuringSetup(deLocalizeHref(page.url.pathname)));

	onMount(() => {
		let active = true;
		void getApi('/dev/setup/mode').then((response) => {
			if (!active) return;
			setup = response.code === 200 && response.setup_only ? 'required' : 'done';
			if (response.code === 200 && response.setup_only === false) initWsConn();
		});
		return () => {
			active = false;
		};
	});

	// Approvals waiting for the person; the overview of a server in setup has none.
	$effect(() => {
		if (setup !== 'done') return;
		return pollWhileVisible(async () => {
			const res = await getApi('/dev/confirms');
			if (res.code === 200) {
				pendingConfirms.set(countPending((res as unknown as DevListConfirmsOutput).items));
			}
		}, 10000);
	});

	// A follow-up can finish while the drawer is closed: mark the assistant button until it is opened.
	let unread = $state(false);
	const tracker = unreadTracker({
		get: () => browserTaskStorage.getItem(`banbot.agent.seen/${$site.apiHost}`),
		set: (value) => browserTaskStorage.setItem(`banbot.agent.seen/${$site.apiHost}`, value)
	});
	$effect(() => {
		if (setup !== 'done') return;
		const open = showAgent;
		if (open) unread = false;
		return pollWhileVisible(async () => {
			try {
				const { sessions } = await listSessions(false);
				if (open === showAgent) unread = tracker(sessions, open);
			} catch {
				// The next poll tries again.
			}
		}, 10000);
	});

	let showLogs = $state(false);
	let logs = $state('');
	let logCursor = $state('');

	async function fetchLogs(cursor?: string) {
		const params = cursor ? { cursor } : {};
		const res = await getApi('/dev/logs', params);
		if (res.code === 200) {
			if (cursor) {
				// the cursor points at older text, so it goes above what is shown
				logs = res.data + logs;
			} else {
				logs = res.data;
			}
			logCursor = res.next_cursor ?? '';
		} else {
			console.error('get logs failed', res);
			alerts.error(res.msg || 'get logs failed');
		}
	}

	let logsButton = $state<HTMLButtonElement>();
	let logsClose = $state<HTMLButtonElement>();

	function toggleLogs() {
		showLogs = !showLogs;
		if (showLogs) {
			if (!logs) fetchLogs();
			void tick().then(() => logsClose?.focus());
		} else {
			logsButton?.focus();
		}
	}
</script>

<AppShell groups={navGroups} homeHref={localizeHref('/')} storageKey="banbot-dev-rail">
	{#snippet topStart()}
		<Palette
			host={$site.apiHost}
			buildProject={clickCompile}
			openLogs={() => {
				if (!showLogs) toggleLogs();
			}}
		/>
	{/snippet}
	{#snippet topEnd()}
		<button
			type="button"
			class="btn btn-sm {$site.compileNeed ? 'btn-primary' : 'btn-ghost'} max-sm:btn-square"
			aria-label={m.build()}
			title={m.build()}
			disabled={$site.building}
			onclick={clickCompile}
		>
			{#if $site.building}
				<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
			{:else}
				<Icon name="refresh" class="size-[1.125rem]" />
			{/if}
			<span class="hidden sm:inline">{m.build()}</span>
		</button>
		<button
			type="button"
			class="btn btn-ghost btn-sm btn-square"
			aria-label={m.logs()}
			title={m.logs()}
			aria-expanded={showLogs}
			bind:this={logsButton}
			onclick={toggleLogs}
		>
			<Icon name="terminal" class="size-[1.125rem]" />
		</button>
		<ThemeSwitch />
		<button
			type="button"
			class="btn btn-sm btn-square relative {showAgent ? 'btn-primary' : 'btn-ghost'}"
			title={unread ? m.ux5_agent_unread() : m.agent_title()}
			aria-label={unread ? m.ux5_agent_unread() : m.agent_title()}
			aria-expanded={showAgent}
			aria-controls={showAgent ? 'agent-panel' : undefined}
			bind:this={agentButton}
			onclick={() => (showAgent = !showAgent)}
			><Icon name="academic" class="size-[1.125rem]" />{#if unread}<span
					class="status status-primary absolute top-1 right-1"
					aria-hidden="true"
				></span>{/if}</button
		>
	{/snippet}
	{#snippet topProgress()}
		{#if $site.heavyProgress > 0 && $site.heavyProgress < 1}
			<progress
				class="progress progress-primary absolute inset-x-0 -bottom-px h-0.5 w-full rounded-none"
				aria-label={$site.heavyName || m.loading()}
				value={$site.heavyProgress}
				max="1"
			></progress>
		{/if}
	{/snippet}

	<div class="flex min-w-0 flex-1 flex-col-reverse lg:flex-row lg:items-start">
		<main class="flex min-w-0 flex-1 flex-col self-stretch">
			{#if usable || setup === 'done'}
				{@render children()}
			{:else if setup === 'required'}
				<SetupRequired />
			{/if}
		</main>
		{#if showAgent}
			<AgentPanel
				live={false}
				scope={`dev/${$site.apiHost}`}
				context={{ ...pageContext(page.url), ...selection }}
				close={closeAgent}
			/>
		{/if}
	</div>
</AppShell>

{#if showLogs}
	<div
		class="bb-logs"
		role="dialog"
		aria-modal="true"
		aria-label={m.logs()}
		use:trapFocus={{ onEscape: toggleLogs }}
	>
		<button
			type="button"
			class="bb-logs-scrim"
			aria-label={m.close()}
			tabindex="-1"
			onclick={toggleLogs}
		></button>
		<div class="bb-logs-panel">
			<div class="bb-panel-head">
				<h2 class="bb-panel-title">{m.logs()}</h2>
				<button
					type="button"
					class="btn btn-ghost btn-sm"
					disabled={!logCursor}
					onclick={() => logCursor && fetchLogs(logCursor)}
				>
					<Icon name="download" class="size-4" />{m.load_more()}
				</button>
				<button type="button" class="btn btn-ghost btn-sm" onclick={() => fetchLogs()}>
					<Icon name="refresh" class="size-4" />{m.refresh()}
				</button>
				<CopyButton text={() => formatLogTimes(logs, $displayTimezone)} label={m.copy()} />
				<button
					type="button"
					class="btn btn-ghost btn-sm btn-square"
					aria-label={m.close()}
					bind:this={logsClose}
					onclick={toggleLogs}
				>
					<Icon name="x" class="size-4" />
				</button>
			</div>
			<!-- svelte-ignore a11y_no_noninteractive_tabindex -->
			<pre class="bb-logs-body" tabindex="0">{formatLogTimes(logs, $displayTimezone)}</pre>
		</div>
	</div>
{/if}

<svelte:window
	onkeydown={(event) => {
		if (event.key === 'Escape' && showLogs) toggleLogs();
	}}
/>

<style>
	.bb-logs {
		position: fixed;
		inset: 0;
		z-index: 40;
		display: flex;
		justify-content: flex-end;
	}
	.bb-logs-scrim {
		position: absolute;
		inset: 0;
		background: rgb(0 0 0 / 0.45);
	}
	.bb-logs-panel {
		position: relative;
		display: flex;
		flex-direction: column;
		width: min(64rem, 100vw);
		height: 100dvh;
		background: var(--color-base-100);
		border-left: 1px solid var(--color-base-300);
	}
	.bb-logs-body {
		flex: 1;
		overflow: auto;
		padding: 0.75rem 1rem;
		font-size: 0.75rem;
		line-height: 1.55;
		white-space: pre-wrap;
		word-break: break-all;
	}
</style>
