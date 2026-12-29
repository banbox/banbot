<script lang="ts">
	import { page } from '$app/state';
	import { goto } from '$app/navigation';
	import Icon from '$lib/Icon.svelte';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { ctx, save, acc, loadAccounts, activeAcc } from '$lib/dash/store';
	import type { BotAccount, BotTicket } from '$lib/dash/types';
	import * as m from '../../lib/paraglide/messages.js';
	import { alerts } from '$lib/stores/alerts';
	import AddBot from '$lib/dash/AddBot.svelte';
	import Modal from '$lib/kline/Modal.svelte';
	import { site } from '$lib/stores/site';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { onMount, setContext } from 'svelte';
	import {
		AppShell,
		closeOnEscape,
		EmptyState,
		Skeleton,
		ThemeSwitch,
		type NavGroup
	} from '$lib/ui';
	import { factorMenuEnabled } from '$lib/results/live-api';
	import { feedStale } from '$lib/dash/feed';
	import { getAccApi } from '$lib/netio';
	import AgentPanel from '$lib/agent/AgentPanel.svelte';
	import { agentAsk } from '$lib/agent/ask';
	import Palette from '../../lib/palette/Palette.svelte';
	import {
		agentContext,
		agentScope,
		pageContext,
		type PageContext,
		type SetAgentContext
	} from '$lib/agent/api';
	import { approvalList, refreshApprovals, resetApprovals } from '$lib/dash/approvals';
	import { killSwitch, resetKillSwitch, watchKillSwitch } from '$lib/dash/ai-safety';

	const aiPaused = $derived($killSwitch?.data?.on === true);
	$effect(() => {
		resetKillSwitch();
		if (!apiReady || !$acc.token || !$acc.account) return;
		const stop = watchKillSwitch();
		return () => {
			stop();
			resetKillSwitch();
		};
	});

	const pendingApprovals = $derived(
		$approvalList?.data?.enabled ? $approvalList.data.pending_count : 0
	);
	const apiReady = $derived($site.apiReady);
	$effect(() => {
		resetApprovals();
		if (!apiReady || !$acc.token || !$acc.account) return;
		const refresh = () => {
			void refreshApprovals();
		};
		refresh();
		window.addEventListener('focus', refresh);
		const timer = window.setInterval(refresh, 30_000);
		return () => {
			window.removeEventListener('focus', refresh);
			window.clearInterval(timer);
			resetApprovals();
		};
	});
	import { diagnosticScope, matchesDiagnosticScope } from '$lib/dash/diagnostics';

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
		if (!$agentAsk) return;
		if ($acc.token) showAgent = true;
		else agentAsk.set(undefined);
	});

	let { children } = $props();
	let collapsed = $state(false);
	let showAddBot = $state(false);
	let accountsLoaded = $state(false);
	const linkScope = $derived(
		typeof window !== 'undefined' ? diagnosticScope(page.url.searchParams) : undefined
	);
	const scopeReady = $derived(
		!linkScope || (accountsLoaded && $acc.token && matchesDiagnosticScope(linkScope, $acc))
	);
	$effect(() => {
		if (!accountsLoaded || !linkScope || scopeReady) return;
		const target = $ctx.accounts.find(
			(candidate) => candidate.token && matchesDiagnosticScope(linkScope, candidate)
		);
		if (target) {
			$site.apiHost = target.url;
			activeAcc(target);
		}
	});
	$site.apiReady = false;

	// 检查是否在iframe中
	function checkIfInIframe() {
		try {
			$site.isInIframe = window.self !== window.top;
		} catch {
			$site.isInIframe = true;
		}
	}

	const dryRun = $derived($acc.env === 'dry_run');
	const navGroups = $derived<NavGroup[]>([
		{
			label: m.nav_monitor(),
			items: [
				{ href: localizeHref('/dash/board'), label: m.nav_overview(), icon: 'home' },
				{ href: localizeHref('/dash/strat_job'), label: m.strat_job(), icon: 'square-stack-3' },
				{ href: localizeHref('/dash/order'), label: m.order(), icon: 'number-list' },
				{ href: localizeHref('/dash/perf'), label: m.perf(), icon: 'trend' },
				...($factorMenuEnabled
					? [{ href: localizeHref('/dash/factor'), label: m.factor_title(), icon: 'flask' }]
					: [])
			]
		},
		{
			label: m.nav_trading(),
			items: [
				{ href: localizeHref('/dash/exec'), label: m.exec_title(), icon: 'bolt' },
				{ href: localizeHref('/dash/risk'), label: m.exec_risk_title(), icon: 'alert' },
				{ href: localizeHref('/dash/advice'), label: m.advice_title(), icon: 'academic' },
				{
					href: localizeHref('/dash/approvals'),
					label: m.approvals_title(),
					icon: 'check-circle',
					badge: pendingApprovals || undefined
				},
				...(dryRun
					? []
					: [
							{
								href: localizeHref('/dash/tool'),
								label: m.nav_trade_history_dl(),
								icon: 'download'
							},
							{ href: localizeHref('/dash/rebate'), label: m.rebate(), icon: 'dollar' }
						])
			]
		},
		{
			label: m.nav_market(),
			items: [
				{ href: localizeHref('/dash/kline'), label: m.kline(), icon: 'candles' },
				{ href: localizeHref('/dash/series'), label: m.palette_series(), icon: 'table' },
				{ href: localizeHref('/dash/script'), label: m.sc_nav(), icon: 'terminal' }
			]
		},
		{
			label: m.nav_diagnose(),
			items: [
				{ href: localizeHref('/dash/inspect'), label: m.inspect_title(), icon: 'pulse' },
				{ href: localizeHref('/dash/audit'), label: m.live_audit(), icon: 'clipboard-check' },
				{ href: localizeHref('/dash/log'), label: m.logs(), icon: 'document-text' }
			]
		},
		{
			label: m.nav_system(),
			items: [
				{ href: localizeHref('/dash/setting'), label: m.config(), icon: 'setting' },
				{ href: localizeHref('/dash/agent'), label: m.agent_settings_title(), icon: 'academic' },
				{ href: localizeHref('/dash/ai'), label: m.ai_title(), icon: 'link' },
				{ href: localizeHref('/dash/ai/safety'), label: m.ais_nav(), icon: 'shield' },
				{ href: localizeHref('/'), label: m.nav_dev_workbench(), icon: 'code' }
			]
		}
	]);
	// pages keep their last figures when the bot stops answering, so the shell says so
	let unreachableSince = $state(0);
	$effect(() => {
		unreachableSince = 0;
		const url = $acc.url;
		if (!apiReady || !url) return;
		let lastOk = Date.now();
		let failures = 0;
		let stopped = false;
		const check = async () => {
			const ok = await fetch(`${url.replace(/\/$/, '')}/api/ping`, {
				cache: 'no-store',
				signal: AbortSignal.timeout(8000)
			}).then(
				(rsp) => rsp.ok,
				() => false
			);
			if (stopped) return;
			if (ok) {
				lastOk = Date.now();
				failures = 0;
				unreachableSince = 0;
			} else if (++failures >= 2) unreachableSince = lastOk;
		};
		void check();
		const timer = window.setInterval(check, 10_000);
		return () => {
			stopped = true;
			window.clearInterval(timer);
		};
	});

	// the API can answer while the data feed is silent: the status carries feed ages, judged by feedStale
	let stale = $state<ReturnType<typeof feedStale>>(null);
	$effect(() => {
		stale = null;
		const account = $acc;
		if (!apiReady || !account.url || !account.token) return;
		let stopped = false;
		const check = async () => {
			const rsp = await getAccApi('/exec_status').catch(() => undefined);
			if (!stopped && account === $acc) stale = rsp?.code === 200 ? feedStale(rsp.feed) : null;
		};
		void check();
		const timer = window.setInterval(check, 30_000);
		return () => {
			stopped = true;
			window.clearInterval(timer);
		};
	});

	const pageTitle = $derived(
		navGroups
			.flatMap((group) => group.items)
			.filter((item) => page.url.pathname.startsWith(item.href) && item.href.includes('/dash/'))
			.sort((a, b) => b.href.length - a.href.length)[0]?.label
	);

	// 键盘直达暂停/平仓：任何实盘页面上 Tab 两次、回车
	const boardHref = $derived(localizeHref('/dash/board'));
	async function toControls(event: MouseEvent) {
		event.preventDefault();
		if (!document.getElementById('entry-control')) await goto(`${boardHref}#entry-control`);
		// 概览页数据到达后面板才出现
		for (let i = 0; i < 40; i++) {
			const target = document.querySelector<HTMLElement>(
				'#entry-control input, #entry-control button, #entry-control a'
			);
			if (target) {
				target.scrollIntoView({ block: 'center' });
				target.focus();
				return;
			}
			await new Promise((resolve) => setTimeout(resolve, 100));
		}
	}

	let accountMenu = $state<HTMLDetailsElement>();
	// the native <details> dropdown stays open on outside clicks; close it on an outside pointerdown
	$effect(() => {
		const close = (ev: PointerEvent) => {
			if (accountMenu && !accountMenu.contains(ev.target as Node))
				accountMenu.removeAttribute('open');
		};
		window.addEventListener('pointerdown', close);
		return () => window.removeEventListener('pointerdown', close);
	});
	function roleTip(role: string): string {
		switch (role.toLowerCase()) {
			case 'admin':
				return m.role_tip_admin();
			case 'operate':
				return m.role_tip_operate();
			case 'trade':
				return m.role_tip_trade();
			case 'read':
				return m.role_tip_read();
			default:
				return role;
		}
	}

	function clickAccount(acc: BotAccount) {
		activeAcc(acc);
		if (linkScope) location.replace(page.url.pathname);
		else location.reload();
	}

	function loginOk(info: BotTicket) {
		const num = Object.keys(info.accounts!).length;
		alerts.success(`${m.add_bot_ok()}: ${info.name} (${num} accounts)`);
		showAddBot = false;
	}

	onMount(() => {
		let active = true;
		checkIfInIframe();
		loadAccounts().then(() => {
			if (!active) return;
			$site.apiHost = $acc.url;
			$site.liveChart = true;
			$site.apiReady = true;
			$site.apiReadyCbs.forEach((cb) => cb());
			$site.apiReadyCbs = [];
			accountsLoaded = true;
		});
		return () => {
			active = false;
			$site.liveChart = false;
		};
	});
</script>

<svelte:head>
	<title
		>{[pageTitle, $acc.account, dryRun ? m.env_dry_run() : '', 'Banbot']
			.filter(Boolean)
			.join(' · ')}</title
	>
</svelte:head>

<Modal title={m.lb_connect_title()} width={460} bind:show={showAddBot} buttons={[]}>
	<AddBot newBot={loginOk} />
</Modal>

<!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
<div class="contents" onclick={() => ($ctx.clickPage += 1)}>
	<AppShell
		groups={navGroups}
		homeHref={localizeHref('/dash')}
		storageKey="banbot-dash-rail"
		hideTopbar={$site.isInIframe}
		skipLinks={$acc.token
			? [
					{
						href: `${boardHref}#entry-control`,
						label: m.a11y_skip_to_controls(),
						onfollow: toControls
					}
				]
			: []}
		bind:collapsed
	>
		{#snippet topStart()}
			<details class="dropdown min-w-0" bind:this={accountMenu} use:closeOnEscape>
				<summary class="bb-account" title={`${$acc.name}/${$acc.account}`}>
					<span class="sr-only">{m.nav_switch_account()}: </span>
					<span class="bb-account-name"
						>{$acc.name || '-'}<span class="bb-account-sep">/</span>{$acc.account || '-'}</span
					>
					{#if $acc.env}
						<span class="bb-env" class:is-prod={!dryRun}
							>{dryRun ? m.env_dry_run() : $acc.env === 'test' ? m.env_test() : m.env_prod()}</span
						>
					{/if}
					<Icon name="chevron-updown" class="size-3.5 shrink-0" />
				</summary>
				<ul
					class="dropdown-content menu menu-sm z-30 mt-1 max-h-[70dvh] w-64 flex-nowrap overflow-y-auto rounded-md bg-base-100 p-1"
				>
					{#each $ctx.accounts as item (item.id)}
						<li>
							<button
								type="button"
								class="justify-between gap-2 {item.id === $save.current
									? 'font-semibold text-primary'
									: ''}"
								aria-current={item.id === $save.current ? 'true' : undefined}
								onclick={() => {
									accountMenu?.removeAttribute('open');
									clickAccount(item);
								}}
							>
								<span class="wrap-anywhere text-left">{item.name}/{item.account}</span>
								{#if item.role}<span
										class="bb-subtle ml-auto text-xs font-normal"
										title={roleTip(item.role)}>{item.role}</span
									>{/if}
								{#if item.id === $save.current}<Icon name="check" class="size-4 shrink-0" />{/if}
							</button>
						</li>
					{/each}
					<li class="mt-1 border-t border-base-300 pt-1">
						<a href={localizeHref('/dash')}
							><Icon name="square-stack-3" class="size-4" />{m.bot_list()}</a
						>
					</li>
					<li>
						<button
							type="button"
							onclick={() => {
								accountMenu?.removeAttribute('open');
								showAddBot = true;
							}}
						>
							<Icon name="plus" class="size-4" />{m.add_bot()}
						</button>
					</li>
				</ul>
			</details>
			{#if aiPaused}
				<a class="bb-ai-paused" href={localizeHref('/dash/ai/safety')} title={m.ais_pill_title()}>
					<span class="bb-ai-dot" aria-hidden="true"></span>{m.ais_pill()}
				</a>
			{/if}
			{#key JSON.stringify([$acc.id, $acc.url, $acc.account, $acc.token])}
				<Palette
					live
					host={$acc.url}
					account={$acc}
					ready={$site.apiReady}
					hasFactor={$factorMenuEnabled}
				/>
			{/key}
		{/snippet}
		{#snippet topEnd()}
			<ThemeSwitch />
			<button
				type="button"
				class="btn btn-sm btn-square {showAgent ? 'btn-primary' : 'btn-ghost'}"
				title={m.agent_title()}
				aria-label={m.agent_title()}
				aria-expanded={showAgent}
				aria-controls={showAgent ? 'agent-panel' : undefined}
				bind:this={agentButton}
				disabled={!$acc.token}
				onclick={() => (showAgent = !showAgent)}
				><Icon name="academic" class="size-[1.125rem]" /></button
			>
		{/snippet}

		<div class="flex min-w-0 flex-1 flex-col-reverse lg:flex-row lg:items-start">
			<main class="flex-1 min-w-0 flex flex-col relative self-stretch">
				{#if unreachableSince}
					<div class="alert alert-error alert-soft rounded-none py-2 text-[0.8125rem]" role="alert">
						{m.ux23_unreachable({
							time: fmtTime(unreachableSince, $displayTimezone)
						})}
					</div>
				{/if}
				{#if stale && !unreachableSince}
					<div
						class="alert alert-warning alert-soft rounded-none py-2 text-[0.8125rem]"
						role="status"
					>
						{(stale.noBar ? m.ux24_no_bar : m.ux24_stale_data)({
							minutes: Math.floor(stale.ageMs / 60_000),
							tf: +(stale.tfMs / 60_000).toFixed(2)
						})}
						<span class="break-all">{stale.pair}</span>
					</div>
				{/if}
				{#if accountsLoaded && scopeReady && !$acc.token}
					<div class="bb-page">
						<EmptyState
							icon="cpu"
							title={m.dash_no_account_title()}
							description={m.dash_no_account_desc()}
						>
							<a class="btn btn-sm btn-primary" href={localizeHref('/dash')}>{m.bot_list()}</a>
						</EmptyState>
					</div>
				{:else if scopeReady}
					<!-- a page remounts on an account switch, so it never shows the previous account's data -->
					{#key JSON.stringify([$acc.id, $acc.url, $acc.account, $acc.token])}
						{@render children()}
					{/key}
				{:else if accountsLoaded}
					<div class="bb-page">
						<EmptyState tone="error" icon="alert" title={m.diag_scope_unavailable()} />
					</div>
				{:else}
					<div class="bb-page"><Skeleton lines={4} /></div>
				{/if}
			</main>
			{#if scopeReady && showAgent && $acc.token}
				{#key JSON.stringify([$acc.id, $acc.token])}
					<AgentPanel
						live={true}
						scope={agentScope($acc)}
						account={$acc.account}
						context={{ ...pageContext(page.url), ...selection }}
						close={closeAgent}
					/>
				{/key}
			{/if}
		</div>
	</AppShell>
</div>

<style>
	.bb-account {
		display: flex;
		align-items: center;
		gap: 0.5rem;
		min-width: 0;
		height: 2rem;
		padding-inline: 0.625rem 0.5rem;
		border: 1px solid var(--color-base-300);
		border-radius: var(--radius-field);
		color: var(--color-base-content);
		font-size: 0.8125rem;
		font-weight: 600;
		cursor: pointer;
		list-style: none;
		transition:
			border-color 150ms var(--bb-ease),
			background-color 150ms var(--bb-ease);
	}
	.bb-account::-webkit-details-marker {
		display: none;
	}
	.bb-account:hover {
		background: var(--bb-hover);
		border-color: var(--bb-subtle);
	}
	.bb-account-name {
		min-width: 0;
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
	}
	.bb-account-sep {
		margin-inline: 0.25rem;
		color: var(--bb-subtle);
		font-weight: 400;
	}
	.bb-env {
		flex: none;
		padding: 0 0.375rem;
		border-radius: 0.1875rem;
		background: var(--color-base-200);
		color: var(--bb-muted);
		font-size: 0.6875rem;
		font-weight: 600;
		line-height: 1.25rem;
	}
	.bb-ai-paused {
		display: inline-flex;
		flex: none;
		align-items: center;
		gap: 0.375rem;
		height: 2rem;
		padding-inline: 0.5rem;
		border: 1px solid var(--color-error);
		border-radius: var(--radius-field);
		color: var(--color-error);
		font-size: 0.75rem;
		font-weight: 600;
		white-space: nowrap;
		transition: background-color 150ms var(--bb-ease);
	}
	.bb-ai-paused:hover {
		background: color-mix(in oklab, var(--color-error) 10%, transparent);
	}
	.bb-ai-paused:focus-visible {
		outline: 2px solid var(--color-error);
		outline-offset: 2px;
	}
	.bb-ai-dot {
		width: 0.4375rem;
		height: 0.4375rem;
		border-radius: 50%;
		background: currentColor;
	}
	.bb-env.is-prod {
		background: color-mix(in oklab, var(--bb-down) 14%, transparent);
		color: var(--bb-down);
	}
</style>
