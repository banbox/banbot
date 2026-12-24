<script lang="ts">
	import { goto } from '$app/navigation';
	import { onMount } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import ConnectHint from '$lib/ai/ConnectHint.svelte';
	import {
		browserTaskStorage,
		checkNames,
		continuationTask,
		onboardingTaskHref,
		readOnboardingStatus,
		type CheckState
	} from '../../lib/dev/onboarding';
	import { getApi } from '../../lib/netio';
	import * as m from '../../lib/paraglide/messages.js';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime';
	import { PageHeader, Panel, EmptyState } from '$lib/ui';
	import { paperDeployHref } from '$lib/backtest/research';

	const checks = {
		data_dir: m.onboarding_data_dir,
		database: m.onboarding_database,
		market_data: m.onboarding_market_data,
		strategy: m.strategy,
		backtest: m.onboarding_first_backtest
	};
	const stateLabels: Record<CheckState, () => string> = {
		ready: m.onboarding_ready,
		missing: m.onboarding_missing,
		error: m.onboarding_error,
		blocked: m.onboarding_blocked
	};
	const stateClasses: Record<CheckState, string> = {
		ready: 'badge-success',
		missing: 'badge-warning',
		error: 'badge-error',
		blocked: 'badge-ghost'
	};
	// 环境检查留在就绪面板；策略与回测的状态并入下方链路
	const envChecks = checkNames.filter((name) => name !== 'strategy' && name !== 'backtest');
	const docsHref = $derived(`https://docs.banbot.site/${getLocale()}/guide/quick_local`);

	let probing = $state(true);
	let loading = $state(true);
	let failure = $state<'access' | 'request'>();
	let status = $state<ReturnType<typeof readOnboardingStatus>>();
	let continuation = $state<Awaited<ReturnType<typeof continuationTask>>>();
	let revision = 0;
	const readyCount = $derived(
		status ? checkNames.filter((name) => status?.[name] === 'ready').length : 0
	);
	// 设置模式下研究功能不可用，链路只保留说明
	const research = $derived(!status?.setupOnly);

	async function refresh() {
		const current = ++revision;
		const active = () => current === revision;
		loading = true;
		status = undefined;
		failure = undefined;
		continuation = undefined;
		const response = await getApi('/dev/onboarding/status');
		if (!active()) return;
		status = readOnboardingStatus(response);
		loading = false;
		if (!status) {
			failure = response.code === 401 || response.code === 403 ? 'access' : 'request';
			return;
		}
		const task = await continuationTask(getApi, browserTaskStorage, status, active);
		if (active()) continuation = task;
	}

	onMount(() => {
		const current = revision;
		void getApi('/ping').then((response) => {
			if (current !== revision) return;
			// a bot answers "pong"; the development server answers "dev"
			if (response.code === 200 && response.status === 'pong') {
				void goto(localizeHref('/dash'));
				return;
			}
			probing = false;
			void refresh();
		});
		return () => {
			revision++;
		};
	});
</script>

<svelte:head><title>{m.nav_overview()} · Banbot</title></svelte:head>

{#snippet stateBadge(state: CheckState)}
	<span class={'badge badge-sm badge-soft ' + stateClasses[state]}>{stateLabels[state]()}</span>
{/snippet}

{#snippet skeletonRows(count: number)}
	<ul class="divide-y divide-base-300" role="status" aria-label={m.loading()}>
		{#each [...Array(count).keys()] as _i (_i)}
			<li class="flex items-center gap-3 px-4 py-2.5">
				<span class="skeleton h-4 w-28"></span>
				<span class="skeleton h-4 w-12"></span>
				<span class="skeleton ml-auto h-4 w-24"></span>
			</li>
		{/each}
	</ul>
{/snippet}

<div class="bb-page bb-page-mid">
	<PageHeader title={m.nav_overview()}>
		{#snippet meta()}
			{#if status}
				<span
					class="badge badge-soft {readyCount === checkNames.length
						? 'badge-success'
						: 'badge-warning'}"
				>
					{m.dev_home_ready_count({ ready: readyCount, total: checkNames.length })}
				</span>
			{/if}
		{/snippet}
		{#snippet actions()}
			<button type="button" class="btn btn-sm" disabled={probing || loading} onclick={refresh}>
				<Icon name="refresh" class="size-4" />{m.refresh()}
			</button>
		{/snippet}
	</PageHeader>
	<ConnectHint live={false} />

	{#if status?.setupOnly}
		<p class="alert alert-info alert-soft text-sm" role="status">
			<Icon name="info" class="size-4" />
			<span>
				{m.onboarding_setup_only()}
				{#if status.setupReason}<span class="block break-words font-medium"
						>{status.setupReason}</span
					>{/if}
			</span>
		</p>
	{/if}

	{#if continuation}
		<div class="alert alert-soft flex-wrap justify-between" role="status">
			<p class="text-sm font-medium">{m.onboarding_resume()}</p>
			<a class="btn btn-primary btn-sm" href={localizeHref(onboardingTaskHref(continuation))}>
				{continuation.kind === 'download' ? m.wp15_download_task() : m.backtest()} #{continuation.id}
				<Icon name="arrow-right" class="size-4" />
			</a>
		</div>
	{/if}

	<div class="grid gap-4 xl:grid-cols-[minmax(0,2fr)_minmax(0,3fr)] xl:items-start">
		<Panel title={m.dev_home_readiness()} flush>
			{#if probing || loading}
				{@render skeletonRows(envChecks.length)}
			{:else if failure}
				<EmptyState
					tone="error"
					icon="alert"
					title={failure === 'access' ? m.onboarding_access() : m.onboarding_unavailable()}
				>
					<a class="btn btn-sm" href={docsHref} target="_blank" rel="noreferrer">
						{m.onboarding_install()}<Icon name="external" class="size-3.5" />
					</a>
					{#if failure === 'request'}
						<a class="btn btn-sm" href={localizeHref('/setting')}>{m.onboarding_setup()}</a>
					{/if}
				</EmptyState>
			{:else if status}
				<ul class="divide-y divide-base-300">
					{#each envChecks as name (name)}
						<li class="flex flex-wrap items-center gap-x-3 gap-y-1 px-4 py-2.5">
							<h3 class="text-sm font-medium">{checks[name]()}</h3>
							{@render stateBadge(status[name])}
							<div class="ml-auto flex flex-wrap items-center gap-x-4 gap-y-1 text-[0.8125rem]">
								{#if name === 'data_dir'}
									<a class="btn btn-ghost btn-xs" href={docsHref} target="_blank" rel="noreferrer">
										{m.onboarding_install()}<Icon name="external" class="size-3.5" />
									</a>
								{:else if name === 'database'}
									<a class="btn btn-ghost btn-xs" href={localizeHref('/setting')}
										>{m.onboarding_setup()}</a
									>
								{:else if !status.setupOnly && name === 'market_data'}
									<a class="btn btn-ghost btn-xs" href={localizeHref('/data')}
										>{m.onboarding_data_gaps()}</a
									>
								{/if}
							</div>
						</li>
					{/each}
				</ul>
			{/if}
		</Panel>

		{#if !probing}
			<Panel title={m.dev_home_pipeline()} flush>
				<ol class="bb-chain divide-y divide-base-300">
					<li>
						<span class="bb-chain-no" aria-hidden="true">1</span>
						<div class="bb-chain-main">
							<h3>{m.strategy()}</h3>
							{#if status}{@render stateBadge(status.strategy)}{/if}
							<p title={m.dev_home_strategy_desc()}>{m.dev_home_strategy_desc()}</p>
						</div>
						<div class="bb-chain-links">
							<a
								class="btn btn-ghost btn-xs"
								href="https://github.com/banbox/banstrats"
								target="_blank"
								rel="noreferrer"
							>
								{m.browse_example_strategy()}<Icon name="external" class="size-3.5" />
							</a>
							{#if research}
								<a class="btn btn-ghost btn-xs" href={localizeHref('/setting?tab=build')}
									>{m.build()}</a
								>
								<a class="btn btn-sm" href={localizeHref('/strategy')}>{m.dev_open_editor()}</a>
							{/if}
						</div>
					</li>
					<li>
						<span class="bb-chain-no" aria-hidden="true">2</span>
						<div class="bb-chain-main">
							<h3>{m.backtest()}</h3>
							{#if status}{@render stateBadge(status.backtest)}{/if}
							{#if research && status?.latestBacktest}
								<a
									class="link link-primary text-[0.8125rem] whitespace-nowrap"
									href={localizeHref(onboardingTaskHref(status.latestBacktest))}
								>
									{m.dev_home_latest_backtest({ id: status.latestBacktest.id })}
								</a>
							{/if}
							<p title={m.dev_home_backtest_desc()}>{m.dev_home_backtest_desc()}</p>
						</div>
						<div class="bb-chain-links">
							{#if research}
								{#if status && status.backtest !== 'ready' && status.strategy === 'ready'}
									<a
										class="btn btn-ghost btn-xs"
										href={localizeHref('/setting#setup-group-starter')}
										>{m.setup_first_strategy()}</a
									>
								{/if}
								<a class="btn btn-ghost btn-xs" href={localizeHref('/backtest')}
									>{m.backtest_history()}</a
								>
								<a class="btn btn-sm" href={localizeHref('/backtest/new')}
									>{m.onboarding_new_backtest()}</a
								>
							{/if}
						</div>
					</li>
					<li>
						<span class="bb-chain-no" aria-hidden="true">3</span>
						<div class="bb-chain-main">
							<h3>{m.optimize()}</h3>
							<p title={m.dev_home_optimize_desc()}>{m.dev_home_optimize_desc()}</p>
						</div>
						<div class="bb-chain-links">
							{#if research}
								<a class="btn btn-sm" href={localizeHref('/optimize')}>{m.opt_workbench()}</a>
							{/if}
						</div>
					</li>
					<li>
						<span class="bb-chain-no" aria-hidden="true">4</span>
						<div class="bb-chain-main">
							<h3>{m.deploy_title()}</h3>
							<p title={m.dev_home_deploy_desc()}>{m.dev_home_deploy_desc()}</p>
						</div>
						<div class="bb-chain-links">
							{#if research}
								{#if status?.latestBacktest && status.backtest === 'ready'}
									<a
										class="btn btn-ghost btn-xs"
										href={localizeHref(paperDeployHref(status.latestBacktest.id))}
									>
										{m.research_paper_preview()} #{status.latestBacktest.id}
									</a>
								{/if}
								<a class="btn btn-ghost btn-xs" href={localizeHref('/tasks')}>{m.task_center()}</a>
								<a class="btn btn-sm" href={localizeHref('/trade')}>{m.dev_open_deploy()}</a>
							{/if}
						</div>
					</li>
					<li>
						<span class="bb-chain-no" aria-hidden="true">5</span>
						<div class="bb-chain-main">
							<h3>{m.nav_live_dashboard()}</h3>
							<p title={m.dev_home_dash_desc()}>{m.dev_home_dash_desc()}</p>
						</div>
						<div class="bb-chain-links">
							<a class="btn btn-sm" href={localizeHref('/dash')}>{m.dev_open_dashboard()}</a>
						</div>
					</li>
				</ol>
			</Panel>
		{/if}
	</div>
</div>

<style>
	.bb-chain > li {
		display: grid;
		grid-template-columns: 1.5rem minmax(0, 1fr) auto;
		align-items: center;
		gap: 0.25rem 0.75rem;
		padding: 0.625rem 1rem;
	}
	.bb-chain-no {
		color: var(--bb-subtle);
		font-size: 0.8125rem;
		font-variant-numeric: tabular-nums;
	}
	.bb-chain-main {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.125rem 0.625rem;
		min-width: 0;
	}
	.bb-chain-main h3 {
		font-size: 0.875rem;
		font-weight: 600;
	}
	.bb-chain-main p {
		flex-basis: 100%;
		font-size: 0.8125rem;
		color: var(--bb-muted);
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
	}
	.bb-chain-links {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		justify-content: flex-end;
		gap: 0.25rem 1rem;
		font-size: 0.8125rem;
	}
	@media (max-width: 767px) {
		.bb-chain > li {
			grid-template-columns: 1.5rem minmax(0, 1fr);
			align-items: start;
		}
		.bb-chain-no {
			padding-top: 0.0625rem;
		}
		.bb-chain-links {
			grid-column: 2;
			justify-content: flex-start;
		}
	}
</style>
