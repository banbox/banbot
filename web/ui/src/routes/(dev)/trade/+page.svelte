<script lang="ts">
	import { lifecycleText } from '$lib/dash/lifecycle-labels';
	import { getContext, onMount } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageDraft } from '$lib/agent/context';
	import { mapDeployPrefill, deploySummary } from '$lib/agent/prefill';
	import { registerFormPrefill } from '$lib/agent/uibus';
	import PrefillNote from '$lib/agent/PrefillNote.svelte';
	import { page } from '$app/state';
	import * as m from '../../../lib/paraglide/messages.js';
	import { fmtTime, formatLogTimes } from '$lib/dateutil';
	import { localizeRunText } from '$lib/deploy/run-text';
	import { displayTimezone } from '$lib/stores/timezone';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime.js';
	import { getApi, postApi, withData, type ApiResult } from '$lib/netio';
	import { getTrials, listTasks, type Task, type Trial } from '$lib/optimize/api';
	import type { BtTask } from '$lib/dev/types';
	import Icon from '$lib/Icon.svelte';
	import ExportPackage from '$lib/dash/ExportPackage.svelte';
	import { PageHeader, EmptyState, Disclosure } from '$lib/ui';
	import { modals } from '$lib/stores/modals';
	import {
		canStop,
		dashboardHref,
		isActive,
		marketAccounts,
		marketsReady,
		preselection,
		previewRequest,
		type Check,
		type Environment,
		type LivePreview,
		type Options,
		type Preview,
		type Run,
		type Source
	} from './deploy';

	const api = '/dev/deploy';
	const pageSize = 50;
	const sourceLabels = { strategy: m.strategy, backtest: m.backtest, trial: m.deploy_trial };
	const areas = { config: m.config, data: m.data, account: m.account };
	const checkLabels = { pass: m.deploy_pass, warn: m.deploy_warn, fail: m.deploy_fail };
	const checkStyles = { pass: 'badge-success', warn: 'badge-warning', fail: 'badge-error' };
	const runStyles: Record<Run['status'], string> = {
		starting: 'badge-info',
		running: 'badge-success',
		stopping: 'badge-warning',
		stopped: '',
		exited: '',
		failed: 'badge-error'
	};
	const checkMessages: Record<string, () => string> = {
		deploy_configuration: m.deploy_configuration,
		deploy_dashboard_port: m.deploy_dashboard_port,
		deploy_paper_execution: m.deploy_paper_execution,
		deploy_database: m.deploy_database,
		deploy_market_symbols: m.deploy_market_symbols,
		deploy_paper_hub: m.deploy_paper_hub,
		deploy_hub_quote: m.deploy_hub_quote,
		deploy_current_binary: m.deploy_current_binary,
		deploy_live_environment: m.deploy_live_environment,
		deploy_live_execution: m.deploy_live_execution,
		deploy_target_credentials: m.deploy_target_credentials,
		deploy_live_feed_review: m.deploy_live_feed_review,
		deploy_live_permission_review: m.deploy_live_permission_review,
		deploy_live_audit_review: m.deploy_live_audit_review,
		deploy_live_markets_ready: m.deploy_live_markets_ready
	};
	const errorMessages: Record<string, () => string> = {
		deploy_local_auth_required: m.deploy_local_auth_required,
		deploy_preflight_required: m.deploy_preflight_required,
		deploy_revision_changed: m.deploy_revision_changed,
		deploy_revision_unavailable: m.deploy_revision_unavailable,
		deploy_preflight_changed: m.deploy_preflight_changed,
		deploy_start_unavailable: m.deploy_start_unavailable,
		deploy_stop_unavailable: m.deploy_stop_unavailable,
		deploy_source_unavailable: m.deploy_source_unavailable,
		deploy_paper_account_required: m.deploy_paper_account_required,
		deploy_live_account_required: m.deploy_live_account_required,
		deploy_market_accounts: m.deploy_market_accounts
	};
	const runLabels = {
		starting: m.deploy_starting,
		running: m.running,
		stopping: m.deploy_stopping,
		stopped: m.deploy_stopped,
		exited: m.deploy_exited,
		failed: m.deploy_fail
	};

	let options = $state<Options>();
	let optionsError = $state('');
	let loadingOptions = $state(true);
	let showExport = $state(false);
	let source = $state<Source>('strategy');
	let strategy = $state('');
	let backtestId = $state<number>();
	let optimizationId = $state<number>();
	let trial = $state('');
	let account = $state('');
	// one paper account per market of a multi-market deployment (markets of one venue share an account)
	let marketPaper = $state<Record<string, string>>({});
	let port = $state<number | undefined>(18081);
	let backtests = $state<BtTask[]>([]);
	let backtestCursor = $state<string>();
	let optimizations = $state<Task[]>([]);
	let trials = $state<Trial[]>([]);
	let sourceError = $state('');
	let loadingSource = $state(false);
	let trialError = $state('');
	let loadingTrials = $state(false);
	let loadedBacktests = false;
	let loadedOptimizations = false;

	const markets = $derived(options?.markets ?? []);
	const multi = $derived(markets.length > 1);
	const paperPick = $derived(
		multi
			? marketAccounts(
					markets,
					Object.fromEntries(
						markets.map((market) => [
							market.label,
							options?.paper_accounts.includes(marketPaper[market.label])
								? marketPaper[market.label]
								: ''
						])
					)
				)
			: undefined
	);
	// the account(s) the header and confirmations name; a multi-market deployment picks one per market
	const paperNames = $derived(
		multi
			? [...new Set([paperPick?.account, ...Object.values(paperPick?.accounts ?? {})])]
					.filter(Boolean)
					.join(' + ')
			: account
	);
	const request = $derived(
		previewRequest(
			source,
			{
				strategy: options?.strategies.includes(strategy) ? strategy : '',
				revision: options?.revision,
				taskId: source === 'backtest' ? backtestId : optimizationId,
				trial: trials.some((item) => item.id === trial) ? trial : ''
			},
			multi ? (paperPick?.account ?? '') : options?.paper_accounts.includes(account) ? account : '',
			port,
			paperPick?.accounts
		)
	);
	const requestKey = $derived(JSON.stringify(request));
	let paperResult = $state<{ key: string; data: Preview }>();
	const preview = $derived(paperResult?.key === requestKey ? paperResult?.data : undefined);
	let workingPaper = $state(false);
	let paperError = $state('');

	let liveAccount = $state('');
	let marketLive = $state<Record<string, string>>({});
	const livePick = $derived(
		multi
			? marketAccounts(
					markets,
					Object.fromEntries(
						markets.map((market) => [
							market.label,
							options?.live_accounts.includes(marketLive[market.label])
								? marketLive[market.label]
								: ''
						])
					)
				)
			: undefined
	);
	let env = $state<Environment>('prod');
	let liveResult = $state<LivePreview>();
	let workingLive = $state(false);
	let liveError = $state('');

	let runs = $state<Run[]>([]);
	let run = $state<Run>();
	let runId = $state('');
	let runsError = $state('');
	let runError = $state('');
	let loadingRuns = $state(true);
	let action = $state<'start' | 'stop'>();
	let actionError = $state('');
	let refreshing = false;
	let runRequest = 0;
	let mounted = false;
	const dashHref = $derived(dashboardHref(run?.dash_url));

	// The assistant sees a short summary of the choices (no account name or port) and may fill them
	// in. It cannot start anything: previewing and starting stay with the person. Paper accounts only.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({
			draft: pageDraft(
				'deploy',
				deploySummary({
					source,
					strategy,
					taskId: source === 'backtest' ? backtestId : optimizationId,
					trial,
					hasAccount: !!account
				})
			)
		});
		return () => setAgentContext?.({});
	});
	let prefilled = $state(false);
	let restorePrefill = $state<() => void>();
	$effect(() =>
		registerFormPrefill('deploy', (fields) => {
			if (!options)
				return {
					applied: false,
					reason: 'form_not_open',
					detail: 'deployment options are not loaded'
				};
			const mapped = mapDeployPrefill(fields, {
				strategies: options.strategies,
				paperAccounts: options.paper_accounts
			});
			if (!mapped.ok) return { applied: false, reason: mapped.reason, detail: mapped.detail };
			const before = { source, strategy, backtestId, optimizationId, trial, account, port };
			const next = mapped.values;
			if (next.source !== undefined && next.source !== source) {
				source = next.source;
				void loadSource();
			}
			if (next.strategy !== undefined) strategy = next.strategy;
			if (next.taskId !== undefined) {
				if (source === 'backtest') backtestId = next.taskId;
				else if (source === 'trial') optimizationId = next.taskId;
			}
			if (next.trial !== undefined) trial = next.trial;
			if (next.account !== undefined) account = next.account;
			if (next.port !== undefined) port = next.port;
			clearPaper();
			const restore = () => {
				const reload = before.source !== source;
				({ source, strategy, backtestId, optimizationId, trial, account, port } = before);
				clearPaper();
				prefilled = false;
				if (reload) void loadSource();
			};
			prefilled = true;
			restorePrefill = restore;
			return { applied: true, detail: `filled ${mapped.fields.join(', ')}`, undo: restore };
		})
	);

	function errorText(result: ApiResult) {
		const code = result.msg?.match(/\bdeploy_[a-z_]+\b/)?.[0];
		return (
			(code && Object.hasOwn(errorMessages, code) ? errorMessages[code]() : result.msg) ||
			m.deploy_request_failed()
		);
	}

	onMount(() => {
		mounted = true;
		const params = page.url.searchParams;
		const preset = preselection(params);
		source = preset.source;
		strategy = preset.strategy;
		backtestId = source === 'backtest' ? preset.taskId : undefined;
		optimizationId = source === 'trial' ? preset.taskId : undefined;
		trial = preset.trial;
		runId = params.get('run') ?? '';
		void loadOptions();
		void loadSource();
		void loadRuns(true);
		if (runId) void loadRun(runId);
		const timer = setInterval(() => {
			if (runId && !action && (!run || isActive(run.status) || runError)) void loadRun(runId);
		}, 2000);
		return () => {
			mounted = false;
			clearInterval(timer);
		};
	});

	/** The accounts of a run: the distinct accounts of its markets (one account for a single-market run). */
	function runAccounts(item: Run) {
		const names = [...new Set((item.markets ?? []).map((section) => section.account))];
		return names.length > 1 ? names.join(' + ') : item.account;
	}

	/** One lifecycle section per market; older runs have the lifecycle at the top only. */
	const runText = (text: string) =>
		localizeRunText(text, (key, args) => (m[key] as (args?: { code: string }) => string)(args));

	function runSections(item: Run) {
		return item.markets?.length
			? item.markets
			: [{ account: item.account, lifecycle: item.lifecycle }];
	}

	async function loadOptions() {
		loadingOptions = true;
		optionsError = '';
		const result = await withData(getApi(`${api}/options`));
		loadingOptions = false;
		if (result.code !== 200 || !result.data) {
			optionsError = errorText(result);
			return;
		}
		options = result.data;
		if (options?.paper_accounts.length === 1) account = options.paper_accounts[0];
		if (options?.live_accounts.length === 1) liveAccount = options.live_accounts[0];
		for (const market of options?.markets ?? []) {
			if (options?.paper_accounts.length === 1)
				marketPaper[market.label] = options.paper_accounts[0];
			if (options?.live_accounts.length === 1) marketLive[market.label] = options.live_accounts[0];
		}
	}

	async function loadSource(older = false) {
		const selected = source;
		if (
			selected === 'strategy' ||
			(selected === 'backtest' && loadedBacktests && !older) ||
			(selected === 'trial' && loadedOptimizations)
		)
			return;
		loadingSource = true;
		sourceError = '';
		if (selected === 'backtest') {
			const result = await getApi('/dev/bt_tasks', {
				mode: 'backtest',
				limit: pageSize,
				cursor: older ? backtestCursor : undefined
			});
			if (result.code === 200 && Array.isArray(result.items)) {
				const tasks: BtTask[] = result.items;
				backtestCursor = result.next_cursor || undefined;
				backtests = [...backtests, ...tasks.filter((task) => task.status === 3)];
				loadedBacktests = true;
			} else sourceError = errorText(result);
		} else {
			const result = await listTasks();
			if (result.code === 200 && Array.isArray(result.data)) {
				optimizations = result.data.filter((task) => task.status === 3);
				loadedOptimizations = true;
			} else sourceError = errorText(result);
		}
		loadingSource = false;
	}

	$effect(() => {
		const id = source === 'trial' ? optimizationId : undefined;
		trials = [];
		trialError = '';
		loadingTrials = false;
		if (!id) return;
		let current = true;
		void loadTrials(id, () => current);
		return () => {
			current = false;
		};
	});

	async function loadTrials(
		id: number,
		current = () => source === 'trial' && optimizationId === id
	) {
		loadingTrials = true;
		trialError = '';
		const result = await getTrials(id);
		if (!current()) return;
		const items = result.data?.trials;
		if (result.code === 200 && Array.isArray(items))
			trials = items.filter((item) => item.status === 'ok');
		else trialError = errorText(result);
		loadingTrials = false;
	}

	function clearPaper() {
		paperResult = undefined;
		paperError = '';
		clearLive();
	}

	function clearLive() {
		liveResult = undefined;
		liveError = '';
	}

	async function makePreview(event: SubmitEvent) {
		event.preventDefault();
		if (!request || workingPaper || action || workingLive) return;
		const key = requestKey;
		clearPaper();
		workingPaper = true;
		const result = await withData(postApi(`${api}/preview`, request));
		workingPaper = false;
		if (key !== requestKey) return;
		if (result.code === 200 && result.data) paperResult = { key, data: result.data };
		else paperError = errorText(result);
	}

	async function makeLivePreview(event: SubmitEvent) {
		event.preventDefault();
		const target = multi
			? livePick
			: liveAccount
				? { account: liveAccount, accounts: undefined }
				: undefined;
		if (!preview || !target || workingLive) return;
		const id = preview.id;
		clearLive();
		workingLive = true;
		const result = await withData(
			postApi(`${api}/live-preview`, {
				id,
				account: target.account,
				...(target.accounts ? { accounts: target.accounts } : {}),
				env
			})
		);
		workingLive = false;
		if (preview?.id !== id) return;
		if (result.code === 200 && result.data) liveResult = result.data;
		else liveError = errorText(result);
	}

	async function loadRuns(selectDefault = false) {
		loadingRuns = true;
		runsError = '';
		const result = await withData(getApi(`${api}/runs`), (rsp) => rsp.items);
		if (!mounted) return;
		loadingRuns = false;
		if (result.code !== 200 || !Array.isArray(result.data)) {
			runsError = errorText(result);
			return;
		}
		runs = result.data;
		if (selectDefault && !runId) {
			const first = runs.find((item) => isActive(item.status)) ?? runs[0];
			if (first) selectRun(first.id);
		}
	}

	function selectRun(id: string) {
		if (id !== runId) run = runs.find((item) => item.id === id);
		runId = id;
		runError = '';
		actionError = '';
		void loadRun(id, true);
	}

	async function loadRun(id: string, force = false) {
		if (!id || (refreshing && !force)) return;
		const pending = ++runRequest;
		refreshing = true;
		const result = await withData(getApi(`${api}/run`, { id }));
		if (!mounted || pending !== runRequest || runId !== id) return;
		refreshing = false;
		if (result.code !== 200 || !result.data) {
			runError = errorText(result);
			return;
		}
		runError = '';
		updateRun(result.data);
	}

	function updateRun(latest: Run) {
		run = latest;
		runs = runs.some((item) => item.id === latest.id)
			? runs.map((item) => (item.id === latest.id ? latest : item))
			: [latest, ...runs];
	}

	async function changeRun(kind: 'start' | 'stop') {
		const id =
			kind === 'start'
				? preview?.can_start
					? preview.id
					: undefined
				: run && canStop(run.status)
					? run.id
					: undefined;
		if (!id || action) return;
		action = kind;
		actionError = '';
		++runRequest;
		refreshing = false;
		const result = await withData(postApi(`${api}/${kind}`, { id }));
		if (!mounted) return;
		action = undefined;
		if (result.code !== 200) {
			actionError = errorText(result);
			if (kind === 'stop') void loadRun(id, true);
			return;
		}
		if (kind === 'start') startedPreview = id;
		selectRun(result.data?.id || id);
		if (result.data?.status) updateRun(result.data);
	}

	let startedPreview = $state('');

	// 以下只服务于展示：目标概要、检查汇总、主按钮归属、危险操作确认
	const sourceSummary = $derived.by(() => {
		if (source === 'strategy') return strategy;
		if (source === 'backtest') return backtestId ? `#${backtestId}` : '';
		return optimizationId ? `#${optimizationId}${trial ? ` · ${trial}` : ''}` : '';
	});
	const canStart = $derived(!!preview?.can_start && startedPreview !== preview.id);
	const runLive = $derived(!!run && run.status === 'running' && !!dashHref);
	const primary = $derived(!preview ? 'preview' : canStart ? 'start' : runLive ? 'dash' : '');

	function tallyCounts(items: Check[]) {
		const count = (status: Check['status']) =>
			items.filter((item) => item.status === status).length;
		return { pass: count('pass'), warn: count('warn'), fail: count('fail') };
	}
	const severity: Record<Check['status'], number> = { fail: 0, warn: 1, pass: 2 };

	function tally(items: Check[]) {
		const count = (status: Check['status']) =>
			items.filter((item) => item.status === status).length;
		return m.dev_deploy_checks_summary({
			pass: count('pass'),
			warn: count('warn'),
			fail: count('fail')
		});
	}

	async function confirmStart() {
		if (!preview?.can_start || action) return;
		if (
			!(await modals.confirm(
				m.dev_deploy_confirm_start({ account: paperNames, port: port ?? '' }),
				m.deploy_start()
			))
		)
			return;
		await changeRun('start');
	}

	async function confirmStop() {
		if (!run || !canStop(run.status) || action) return;
		if (
			!(await modals.confirm(
				m.dev_deploy_confirm_stop({ account: run.account, id: run.id }),
				m.deploy_stop()
			))
		)
			return;
		await changeRun('stop');
	}
</script>

<svelte:head><title>{m.deploy_title()} · Banbot</title></svelte:head>

{#snippet tallyBadges(items: Check[])}
	{@const t = tallyCounts(items)}
	<span class="flex flex-wrap gap-1" title={tally(items)}>
		{#if t.fail}<span class="badge badge-sm badge-soft badge-error num"
				>{t.fail} {checkLabels.fail()}</span
			>{/if}
		{#if t.warn}<span class="badge badge-sm badge-soft badge-warning num"
				>{t.warn} {checkLabels.warn()}</span
			>{/if}
		{#if !t.fail && !t.warn}<span class="badge badge-sm badge-soft badge-success"
				>{checkLabels.pass()}</span
			>{/if}
	</span>
{/snippet}

{#snippet checks(items: Check[])}
	<ul class="divide-y divide-base-300">
		{#each items.toSorted((a, b) => severity[a.status] - severity[b.status]) as check, _i (_i)}
			<li
				class="grid grid-cols-[4.5rem_minmax(0,1fr)_auto] items-center gap-3 px-4 py-2 text-[0.8125rem]"
			>
				<span class="bb-subtle">{areas[check.area]()}</span>
				<span class="min-w-0 wrap-anywhere">
					{#if Object.hasOwn(checkMessages, check.code)}
						{checkMessages[check.code]()}
					{:else}
						<code class="text-xs">{check.code}</code>
					{/if}
					{#if check.market}<span class="ml-1 bb-subtle">· {check.market}</span
						>{:else if check.account}<span class="ml-1 bb-subtle">· {check.account}</span>{/if}
				</span>
				<span class="badge badge-sm badge-soft {checkStyles[check.status]}"
					>{checkLabels[check.status]()}</span
				>
			</li>
		{:else}
			<li class="px-4 py-2 text-[0.8125rem] bb-muted">{m.deploy_no_checks()}</li>
		{/each}
	</ul>
{/snippet}

{#snippet busyRow()}
	<p class="flex items-center gap-2 text-[0.8125rem] bb-muted" role="status">
		<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
	</p>
{/snippet}

{#snippet fieldError(text: string, retry: () => void)}
	<p class="flex flex-wrap items-center gap-2 text-xs text-error wrap-anywhere" role="alert">
		{text}
		<button type="button" class="btn btn-xs" onclick={retry}>{m.refresh()}</button>
	</p>
{/snippet}

<div class="bb-page">
	<PageHeader title={m.deploy_title()} description={m.dev_deploy_desc()}>
		{#snippet actions()}
			<a class="btn btn-sm" href={localizeHref('/bots')}>
				<Icon name="cpu" class="size-4" />{m.lb_nav_bots()}
			</a>
		{/snippet}
	</PageHeader>

	<!-- 当前环境与目标：滚动时保持可见 -->
	<dl class="deploy-target" aria-label={m.dev_deploy_target()}>
		<div>
			<dt>{m.exec_environment()}</dt>
			<dd><span class="badge badge-sm badge-soft badge-info">{m.dev_deploy_env_paper()}</span></dd>
		</div>
		<div>
			<dt>{m.deploy_source()}</dt>
			<dd>
				{sourceLabels[source]()}
				{#if sourceSummary}<span class="font-medium wrap-anywhere">{sourceSummary}</span
					>{:else}<span class="bb-subtle">{m.dev_deploy_not_selected()}</span>{/if}
			</dd>
		</div>
		<div>
			<dt>{m.account()}</dt>
			<dd>
				{#if paperNames}<span class="font-medium wrap-anywhere">{paperNames}</span>{:else}<span
						class="bb-subtle">{m.dev_deploy_not_selected()}</span
					>{/if}
			</dd>
		</div>
		<div>
			<dt>{m.deploy_port()}</dt>
			<dd class="num">{port ?? '-'}</dd>
		</div>
		{#if options?.revision}
			<div class="min-w-0">
				<dt>{m.deploy_revision()}</dt>
				<dd class="min-w-0">
					<code class="block max-w-56 truncate text-xs" title={options.revision}
						>{options.revision}</code
					>
				</dd>
			</div>
		{/if}
	</dl>

	<div class="grid items-start gap-4 lg:grid-cols-[minmax(0,5fr)_minmax(24rem,4fr)]">
		<div class="flex min-w-0 flex-col gap-4">
			<!-- 1 选择策略与配置 -->
			<section class="bb-panel" aria-labelledby="paper-title">
				<div class="bb-panel-head">
					<h2 id="paper-title" class="bb-panel-title">
						<span class="deploy-no">1</span>{m.dev_deploy_step_select()}
					</h2>
				</div>
				{#if loadingOptions}
					<div
						class="bb-panel-body grid gap-x-4 gap-y-3 sm:grid-cols-2"
						role="status"
						aria-label={m.loading()}
					>
						{#each [...Array(4).keys()] as _i (_i)}
							<div class="flex flex-col gap-2">
								<span class="skeleton h-3 w-20"></span><span class="skeleton h-8 w-full"></span>
							</div>
						{/each}
					</div>
				{:else if optionsError}
					<EmptyState tone="error" icon="alert" title={optionsError}>
						<button type="button" class="btn btn-sm" onclick={loadOptions}
							><Icon name="refresh" class="size-4" />{m.refresh()}</button
						>
					</EmptyState>
				{:else if options}
					<form
						onsubmit={(event) => {
							prefilled = false;
							void makePreview(event);
						}}
					>
						{#if prefilled}
							<div class="px-4 pt-3">
								<PrefillNote
									show={prefilled}
									onundo={restorePrefill}
									ondismiss={() => (prefilled = false)}
								/>
							</div>
						{/if}
						<fieldset
							class="bb-panel-body grid min-w-0 gap-x-4 gap-y-3 sm:grid-cols-2"
							disabled={workingPaper || workingLive || action === 'start'}
						>
							<label class="flex min-w-0 flex-col gap-1 text-sm">
								<span class="bb-muted">{m.deploy_source()}</span>
								<select
									class="select select-sm w-full"
									value={source}
									disabled={loadingSource}
									onchange={(event) => {
										source = event.currentTarget.value as Source;
										clearPaper();
										sourceError = '';
										void loadSource();
									}}
								>
									{#each Object.entries(sourceLabels) as [value, label] (value)}
										<option {value}>{label()}</option>
									{/each}
								</select>
							</label>
							{#if source === 'strategy'}
								<div class="flex min-w-0 flex-col gap-1 text-sm">
									<label class="bb-muted" for="deploy-strategy">{m.strategy()}</label>
									<select
										id="deploy-strategy"
										class="select select-sm w-full"
										bind:value={strategy}
										onchange={clearPaper}
										required
									>
										<option value="">{m.deploy_choose()}</option>
										{#each options.strategies as name (name)}<option value={name}>{name}</option
											>{/each}
									</select>
									{#if !options.strategies.length}
										<p class="text-xs bb-muted">
											{m.deploy_no_strategies()}
											<a class="link link-primary" href={localizeHref('/strategy')}
												>{m.dev_open_editor()}</a
											>
										</p>
									{/if}
								</div>
							{:else if source === 'backtest'}
								<div class="flex min-w-0 flex-col gap-1 text-sm">
									<label class="bb-muted" for="deploy-backtest">{m.backtest()}</label>
									<select
										id="deploy-backtest"
										class="select select-sm w-full"
										bind:value={backtestId}
										onchange={clearPaper}
										required
									>
										<option value={undefined}>{m.deploy_choose()}</option>
										{#if backtestId && !backtests.some((task) => task.id === backtestId)}
											<option value={backtestId}>#{backtestId}</option>
										{/if}
										{#each backtests as task (task.id)}<option value={task.id}
												>#{task.id} · {task.strats}</option
											>{/each}
									</select>
									{#if loadingSource}{@render busyRow()}{/if}
									{#if sourceError}
										{@render fieldError(sourceError, () =>
											loadSource(source === 'backtest' && !!backtestCursor)
										)}
									{/if}
									{#if !loadingSource && !sourceError && !backtests.length && !backtestId}
										<p class="text-xs bb-muted">
											{m.deploy_no_backtests()}
											<a class="link link-primary" href={localizeHref('/backtest/new')}
												>{m.onboarding_new_backtest()}</a
											>
										</p>
									{/if}
									{#if backtestCursor && !sourceError}
										<button
											type="button"
											class="btn btn-ghost btn-xs self-start"
											disabled={loadingSource}
											onclick={() => loadSource(true)}>{m.deploy_older()}</button
										>
									{/if}
								</div>
							{:else}
								<div class="flex min-w-0 flex-col gap-1 text-sm">
									<label class="bb-muted" for="deploy-optimization">{m.optimize()}</label>
									<select
										id="deploy-optimization"
										class="select select-sm w-full"
										bind:value={optimizationId}
										onchange={() => {
											trial = '';
											clearPaper();
										}}
										required
									>
										<option value={undefined}>{m.deploy_choose()}</option>
										{#if optimizationId && !optimizations.some((task) => task.id === optimizationId)}
											<option value={optimizationId}>#{optimizationId}</option>
										{/if}
										{#each optimizations as task (task.id)}<option value={task.id}
												>#{task.id} · {task.strategy}</option
											>{/each}
									</select>
									{#if loadingSource}{@render busyRow()}{/if}
									{#if sourceError}
										{@render fieldError(sourceError, () => loadSource(false))}
									{/if}
									{#if !loadingSource && !sourceError && !optimizations.length && !optimizationId}
										<p class="text-xs bb-muted">
											{m.deploy_no_optimizations()}
											<a class="link link-primary" href={localizeHref('/optimize')}
												>{m.opt_workbench()}</a
											>
										</p>
									{/if}
								</div>
								{#if optimizationId}
									<div class="flex min-w-0 flex-col gap-1 text-sm">
										<label class="bb-muted" for="deploy-trial">{m.deploy_trial()}</label>
										<select
											id="deploy-trial"
											class="select select-sm w-full"
											bind:value={trial}
											onchange={clearPaper}
											disabled={loadingTrials}
											required
										>
											<option value="">{m.deploy_choose()}</option>
											{#each trials as item (item.id)}<option value={item.id}
													>{item.id} · {item.group}</option
												>{/each}
										</select>
										{#if loadingTrials}
											{@render busyRow()}
										{:else if trialError}
											{@render fieldError(trialError, () => {
												if (optimizationId) void loadTrials(optimizationId);
											})}
										{:else if !trials.length}
											<p class="text-xs bb-muted">{m.deploy_no_trials()}</p>
										{/if}
									</div>
								{/if}
							{/if}
							{#if multi}
								<div class="flex min-w-0 flex-col gap-2 text-sm sm:col-span-2">
									<span class="bb-muted">{m.deploy_market_accounts_label()}</span>
									{#each markets as market (market.label)}
										<label class="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)] items-center gap-3">
											<span class="min-w-0 wrap-anywhere"
												>{market.label} · {market.venue} · {market.type}</span
											>
											<select
												class="select select-sm w-full"
												value={marketPaper[market.label] ?? ''}
												onchange={(event) => {
													marketPaper[market.label] = event.currentTarget.value;
													clearPaper();
												}}
												required
											>
												<option value="">{m.deploy_choose()}</option>
												{#each options.paper_accounts as name (name)}<option value={name}
														>{name}</option
													>{/each}
											</select>
										</label>
									{/each}
									<p class="text-xs bb-subtle">{m.deploy_market_accounts_note()}</p>
								</div>
							{:else}
								<div class="flex min-w-0 flex-col gap-1 text-sm">
									<label class="bb-muted" for="deploy-account">{m.account()}</label>
									<select
										id="deploy-account"
										class="select select-sm w-full"
										bind:value={account}
										onchange={clearPaper}
										required
									>
										<option value="">{m.deploy_choose()}</option>
										{#each options.paper_accounts as name (name)}<option value={name}>{name}</option
											>{/each}
									</select>
									{#if !options.paper_accounts.length}
										<p class="text-xs bb-muted">
											{m.deploy_no_paper_accounts()}
											{m.deploy_paper_account_required()}
											<a class="link link-primary" href={localizeHref('/setting')}
												>{m.onboarding_setup()}</a
											>
										</p>
									{/if}
								</div>
							{/if}
							<div class="flex flex-col gap-1 text-sm">
								<label class="bb-muted" for="deploy-port">{m.deploy_port()}</label>
								<input
									id="deploy-port"
									class="input input-sm w-full"
									type="number"
									min="1024"
									max="65535"
									bind:value={port}
									oninput={clearPaper}
									aria-describedby="deploy-port-help"
									required
								/>
								<span id="deploy-port-help" class="text-xs bb-subtle">{m.deploy_port_range()}</span>
							</div>
							<div
								class="flex flex-wrap items-center justify-end gap-2 border-t border-base-300 pt-3 sm:col-span-2"
							>
								{#if paperError}<p
										class="mr-auto min-w-0 text-xs text-error wrap-anywhere"
										role="alert"
									>
										{paperError}
									</p>{/if}
								<button
									class="btn btn-sm"
									class:btn-primary={primary === 'preview'}
									type="submit"
									disabled={!request}
								>
									{#if workingPaper}<span
											class="loading loading-spinner loading-xs"
											aria-hidden="true"
										></span>{/if}
									{workingPaper
										? m.loading()
										: preview
											? m.dev_deploy_recheck()
											: m.deploy_review_paper()}
								</button>
							</div>
						</fieldset>
					</form>
				{/if}
			</section>

			<!-- 2 检查 -->
			<section class="bb-panel" aria-labelledby="preview-title" aria-busy={workingPaper}>
				<div class="bb-panel-head">
					<h2 id="preview-title" class="bb-panel-title">
						<span class="deploy-no">2</span>{m.dev_deploy_step_check()}
					</h2>
					{#if preview}{@render tallyBadges(preview.checks)}{/if}
				</div>
				{#if preview}
					{#if preview.markets?.length > 1}
						<ul class="divide-y divide-base-300 border-b border-base-300">
							{#each preview.markets as market (market.label)}
								<li class="flex flex-wrap items-center gap-x-3 gap-y-1 px-4 py-2 text-[0.8125rem]">
									<span class="min-w-0 font-medium wrap-anywhere"
										>{market.label} · {market.venue} · {market.type}</span
									>
									<span class="ml-auto bb-muted wrap-anywhere">{market.account}</span>
								</li>
							{/each}
						</ul>
					{/if}
					{@render checks(preview.checks)}
					{#if preview.config}
						<details class="border-t border-base-300 px-4 py-2">
							<summary class="cursor-pointer text-[0.8125rem] font-medium"
								>{m.deploy_generated_config()}</summary
							>
							<pre
								class="mt-2 max-h-64 overflow-auto rounded bg-base-200 p-3 text-xs"
								tabindex="0"
								aria-label={m.deploy_generated_config()}>{preview.config}</pre>
						</details>
					{/if}
				{:else}
					<div class="bb-panel-body">
						{#if workingPaper}
							{@render busyRow()}
						{:else}
							<p class="text-[0.8125rem] bb-muted" role="status">{m.deploy_no_preview()}</p>
						{/if}
					</div>
				{/if}
			</section>

			<!-- 3 部署 -->
			<section class="bb-panel" aria-labelledby="start-title">
				<div class="bb-panel-head">
					<h2 id="start-title" class="bb-panel-title">
						<span class="deploy-no">3</span>{m.dev_deploy_step_start()}
					</h2>
				</div>
				<div class="bb-panel-body flex flex-wrap items-center gap-x-4 gap-y-2 text-[0.8125rem]">
					{#if !preview}
						<p class="bb-muted">{m.dev_deploy_start_wait()}</p>
					{:else if !preview.can_start}
						<p class="flex items-center gap-2 text-error">
							<Icon name="alert" class="size-4 shrink-0" />{m.deploy_blocked()}
						</p>
					{:else if startedPreview === preview.id}
						<p class="mr-auto flex items-center gap-2 text-success" role="status">
							<Icon name="check-circle" class="size-4 shrink-0" />{m.deploy_submitted()}
						</p>
						<a class="link link-primary" href="#runs-title">{m.deploy_runs()}</a>
					{:else}
						<p class="mr-auto min-w-0 flex-1 basis-64 bb-muted">
							{m.dev_deploy_start_note({ account: paperNames, port: port ?? '' })}
						</p>
						<button
							type="button"
							class="btn btn-sm btn-primary"
							disabled={!!action || workingPaper || workingLive}
							onclick={confirmStart}
						>
							{#if action === 'start'}<span
									class="loading loading-spinner loading-xs"
									aria-hidden="true"
								></span>{:else}<Icon name="play" class="size-4" />{/if}
							{action === 'start' ? m.deploy_starting() : m.deploy_start()}
						</button>
					{/if}
				</div>
			</section>

			<!-- 实盘配置预览：只读 -->
			<Disclosure
				variant="panel"
				title={m.deploy_live()}
				open={!!liveResult}
				hint={m.dev_deploy_live_desc()}
			>
				{#snippet actions()}
					{#if liveResult}{@render tallyBadges(liveResult.checks)}{/if}
				{/snippet}
				<div class="bb-panel-body flex flex-col gap-3">
					{#if options && !options.live_accounts.length}
						<p class="text-[0.8125rem]">{m.deploy_no_live_accounts()}</p>
					{:else if !preview}
						<p class="text-[0.8125rem]">{m.deploy_live_needs_preview()}</p>
					{:else if options}
						<form onsubmit={makeLivePreview}>
							<fieldset
								class="grid min-w-0 items-end gap-x-4 gap-y-3 sm:grid-cols-[1fr_1fr_auto]"
								disabled={workingLive}
							>
								{#if multi}
									<div class="flex min-w-0 flex-col gap-2 text-sm sm:col-span-3">
										<span class="bb-muted">{m.deploy_market_live_accounts()}</span>
										{#each markets as market (market.label)}
											<label
												class="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)] items-center gap-3"
											>
												<span class="min-w-0 wrap-anywhere"
													>{market.label} · {market.venue} · {market.type}</span
												>
												<select
													class="select select-sm w-full"
													value={marketLive[market.label] ?? ''}
													onchange={(event) => {
														marketLive[market.label] = event.currentTarget.value;
														clearLive();
													}}
													required
												>
													<option value="">{m.deploy_choose()}</option>
													{#each options.live_accounts as name (name)}<option value={name}
															>{name}</option
														>{/each}
												</select>
											</label>
										{/each}
									</div>
								{:else}
									<label class="flex min-w-0 flex-col gap-1 text-sm">
										<span class="bb-muted">{m.account()}</span>
										<select
											class="select select-sm w-full"
											bind:value={liveAccount}
											onchange={clearLive}
											required
										>
											<option value="">{m.deploy_choose()}</option>
											{#each options.live_accounts as name (name)}<option value={name}
													>{name}</option
												>{/each}
										</select>
									</label>
								{/if}
								<label class="flex min-w-0 flex-col gap-1 text-sm">
									<span class="bb-muted">{m.exec_environment()}</span>
									<select class="select select-sm w-full" bind:value={env} onchange={clearLive}>
										<option value="prod">{m.deploy_prod()}</option>
										<option value="test">{m.deploy_test()}</option>
									</select>
								</label>
								<button
									class="btn btn-sm justify-self-start"
									type="submit"
									disabled={multi ? !livePick : !liveAccount}
								>
									{#if workingLive}<span
											class="loading loading-spinner loading-xs"
											aria-hidden="true"
										></span>{/if}
									{workingLive ? m.loading() : m.deploy_review_live()}
								</button>
							</fieldset>
						</form>
						{#if liveError}<p class="text-xs text-error wrap-anywhere" role="alert">
								{liveError}
							</p>{/if}
					{/if}
				</div>
				{#if preview && liveResult}
					<div
						class="flex flex-wrap items-center gap-2 border-t border-base-300 px-4 py-2 text-[0.8125rem]"
					>
						<span
							class="badge badge-sm badge-soft {env === 'prod' ? 'badge-warning' : 'badge-info'}"
							>{env === 'prod' ? m.deploy_prod() : m.deploy_test()}</span
						>
						<span class="font-medium wrap-anywhere"
							>{multi ? (livePick?.account ?? '') : liveAccount}</span
						>
						{#if env === 'prod'}<span class="text-warning">{m.dev_deploy_live_env_warn()}</span
							>{/if}
					</div>
					{#if liveResult.markets?.length > 1}
						<ul class="divide-y divide-base-300 border-t border-base-300">
							{#each liveResult.markets as market (market.label)}
								<li class="flex flex-wrap items-center gap-x-3 gap-y-1 px-4 py-2 text-[0.8125rem]">
									<span class="min-w-0 font-medium wrap-anywhere"
										>{market.label} · {market.venue} · {market.type}</span
									>
									<span class="bb-muted wrap-anywhere">{market.account}</span>
									<span
										class="badge badge-sm badge-soft ml-auto {market.ready
											? 'badge-success'
											: 'badge-error'}"
										>{market.ready ? m.deploy_market_ready() : m.deploy_market_not_ready()}</span
									>
								</li>
							{/each}
						</ul>
						{#if !marketsReady(liveResult.markets)}
							<p class="px-4 pb-2 text-[0.8125rem] text-error" role="alert">
								{m.deploy_markets_refused()}
							</p>
						{/if}
					{/if}
					<div class="border-t border-base-300">{@render checks(liveResult.checks)}</div>
					<div class="border-t border-base-300 px-4 py-3">
						<h3 class="mb-1.5 text-sm font-semibold">{m.deploy_config_diff()}</h3>
						{#if liveResult.diff}
							<pre
								class="max-h-64 overflow-auto rounded bg-base-200 p-3 text-xs"
								tabindex="0"
								aria-label={m.deploy_config_diff()}>{#each liveResult.diff.split('\n') as line, i (i)}<span
										class:up={line.startsWith('+') && !line.startsWith('+++')}
										class:down={line.startsWith('-') && !line.startsWith('---')}>{line + '\n'}</span
									>{/each}</pre>
						{:else}
							<p class="text-[0.8125rem] bb-muted">{m.deploy_no_diff()}</p>
						{/if}
					</div>
				{/if}
			</Disclosure>
		</div>

		<!-- 运行记录 -->
		<section
			class="bb-panel min-w-0 lg:sticky lg:top-[calc(var(--bb-topbar-h)+3.75rem)] lg:max-h-[calc(100dvh-var(--bb-topbar-h)-5.5rem)] lg:overflow-auto"
			aria-labelledby="runs-title"
		>
			<div class="bb-panel-head">
				<h2 id="runs-title" class="bb-panel-title scroll-mt-28">
					{m.deploy_runs()}{#if runs.length}<span class="ml-2 font-normal bb-subtle num"
							>{runs.length}</span
						>{/if}
				</h2>
				<button
					type="button"
					class="btn btn-ghost btn-sm"
					disabled={loadingRuns || !!action}
					onclick={() => {
						void loadRuns(true);
						if (runId) void loadRun(runId, true);
					}}><Icon name="refresh" class="size-4" />{m.refresh()}</button
				>
			</div>
			<div class="bb-panel-body flex flex-col gap-3">
				{#if runsError}<p class="text-[0.8125rem] text-error wrap-anywhere" role="alert">
						{runsError}
					</p>{/if}
				{#if actionError}<p class="text-[0.8125rem] text-error wrap-anywhere" role="alert">
						{actionError}
					</p>{/if}
				{#if runError}<p class="text-[0.8125rem] text-error wrap-anywhere" role="alert">
						{runError}
					</p>{/if}
				{#if runs.length || runId}
					<label class="flex min-w-0 flex-col gap-1 text-sm">
						<span class="bb-muted">{m.deploy_run()}</span>
						<select
							class="select select-sm w-full"
							value={runId}
							disabled={!!action}
							onchange={(event) => selectRun(event.currentTarget.value)}
						>
							{#if runId && !runs.some((item) => item.id === runId)}<option value={runId}
									>{runId}</option
								>{/if}
							{#each runs as item (item.id)}
								<option value={item.id}
									>{runAccounts(item)} · {runLabels[item.status]()} · {item.id}</option
								>
							{/each}
						</select>
					</label>
				{:else if loadingRuns}
					{@render busyRow()}
				{:else if !runsError}
					<p class="text-[0.8125rem] bb-muted">{m.deploy_no_runs()}</p>
				{/if}
				{#if run}
					<div class="flex flex-wrap items-center gap-2">
						<span class="badge badge-soft {runStyles[run.status]}" role="status"
							>{runLabels[run.status]()}</span
						>
						<span class="text-[0.8125rem] font-medium wrap-anywhere">{runAccounts(run)}</span>
						{#if run.exit_code != null}<span class="text-[0.8125rem] bb-muted"
								>{m.deploy_exit_code({ code: run.exit_code })}</span
							>{/if}
						<span class="ml-auto flex flex-wrap items-center gap-2">
							{#if canStop(run.status)}
								<button
									type="button"
									class="btn btn-sm btn-error btn-outline"
									disabled={!!action}
									onclick={confirmStop}
								>
									{action === 'stop' ? m.deploy_stopping() : m.deploy_stop()}
								</button>
							{/if}
							{#if dashHref}
								<a
									class="btn btn-sm"
									class:btn-primary={primary === 'dash'}
									href={dashHref}
									target="_blank"
									rel="noopener noreferrer"
								>
									{m.dev_open_dashboard()}<Icon name="external" class="size-3.5" />
								</a>
							{/if}
						</span>
					</div>
					{#if runLive}<p class="text-[0.8125rem] bb-muted">{m.dev_deploy_running_hint()}</p>{/if}
					{#if run.error}<p class="text-[0.8125rem] text-error wrap-anywhere" role="alert">
							{runText(run.error)}
						</p>{/if}
					{#each runSections(run) as section, _s (_s)}
						{#if section.lifecycle?.current?.events?.length}
							<details class="border-t border-base-300 pt-3" open>
								<summary class="cursor-pointer text-sm font-semibold"
									>{m.deploy_lifecycle()}{#if section.label}
										· {section.label} · {section.account}{/if}</summary
								>
								<ul class="mt-2 space-y-1 text-[0.8125rem]">
									{#each section.lifecycle.current.events as event, _i (_i)}
										<li class="flex flex-wrap justify-between gap-x-3 wrap-anywhere">
											<span>{lifecycleText(event.kind, event.result)}</span>
											{#if event.at_ms}<time class="num bb-subtle"
													>{fmtTime(event.at_ms, $displayTimezone)}</time
												>{/if}
										</li>
									{/each}
								</ul>
							</details>
						{/if}
					{/each}
					<div class="border-t border-base-300 pt-3">
						<h3 class="mb-1.5 text-sm font-semibold">{m.logs()}</h3>
						{#if run.log}
							<pre
								class="max-h-[40dvh] overflow-auto rounded bg-base-200 p-3 text-xs leading-relaxed whitespace-pre-wrap [overflow-wrap:anywhere]"
								tabindex="0"
								aria-label={m.logs()}>{formatLogTimes(runText(run.log), $displayTimezone)}</pre>
						{:else}
							<p class="text-[0.8125rem] bb-muted">{m.deploy_no_logs()}</p>
						{/if}
					</div>
				{:else if runId && !runError}
					{@render busyRow()}
				{/if}
			</div>
		</section>
	</div>

	<details class="bb-panel">
		<summary class="cursor-pointer px-4 py-2.5 text-sm font-semibold">{m.deploy_manual()}</summary>
		<ol class="deploy-manual border-t border-base-300">
			<li>
				<h3>{m.compile()}</h3>
				<p>{m.trade_compile()}</p>
				<a href={localizeHref('/setting?tab=build')} class="link link-primary">{m.go_compile()}</a>
			</li>
			<li>
				<h3>{m.database()}</h3>
				<p>{m.database_desc()}</p>
				<a
					href="https://questdb.io/docs/"
					target="_blank"
					rel="noreferrer"
					class="link link-primary">{m.document()}</a
				>
			</li>
			<li>
				<h3>{m.edit_config()}</h3>
				<p>{m.trade_edit_config_desc()}</p>
				<a
					href="https://docs.banbot.site/{getLocale()}/guide/configuration.html"
					target="_blank"
					rel="noreferrer"
					class="link link-primary">{m.document()}</a
				>
			</li>
			<li>
				<h3>{m.run_banbot()}</h3>
				<p>{m.run_banbot_desc()}</p>
				<a
					href="https://docs.banbot.site/{getLocale()}/guide/live_trading"
					target="_blank"
					rel="noreferrer"
					class="link link-primary">{m.document()}</a
				>
			</li>
			<li>
				<h3>{m.dashboard()}</h3>
				<p>{m.dashboard_desc()}</p>
				<span class="flex flex-wrap gap-x-3">
					<a href={localizeHref('/dash')} class="link link-primary">{m.dev_open_dashboard()}</a>
					<a href={localizeHref('/bots')} class="link link-primary">{m.lb_next_bots()}</a>
				</span>
			</li>
			<li>
				<h3>{m.lb_export_title()}</h3>
				<p>{m.lb_export_desc()}</p>
				<button type="button" class="link link-primary" onclick={() => (showExport = true)}
					>{m.lb_next_export()}</button
				>
			</li>
		</ol>
	</details>
</div>

<ExportPackage bind:show={showExport} />

<style>
	.deploy-target {
		position: sticky;
		top: var(--bb-topbar-h);
		z-index: 5;
		display: flex;
		flex-wrap: wrap;
		gap: 0.375rem 1.75rem;
		padding: 0.5rem 1rem;
		border: 1px solid var(--color-base-300);
		border-radius: var(--radius-box);
		background: var(--color-base-200);
		font-size: 0.8125rem;
	}
	.deploy-target > div {
		display: flex;
		align-items: center;
		gap: 0.5rem;
		min-width: 0;
	}
	.deploy-target dt {
		color: var(--bb-subtle);
		white-space: nowrap;
	}
	.deploy-target dd {
		display: flex;
		align-items: center;
		gap: 0.375rem;
		min-width: 0;
	}
	.deploy-no {
		display: inline-block;
		min-width: 1.25rem;
		color: var(--bb-subtle);
		font-weight: 500;
		font-variant-numeric: tabular-nums;
	}
	.deploy-manual {
		counter-reset: step;
	}
	.deploy-manual > li {
		counter-increment: step;
		display: grid;
		grid-template-columns: 1.5rem 10rem minmax(0, 1fr) auto;
		align-items: baseline;
		gap: 0.25rem 0.75rem;
		padding: 0.5rem 1rem;
		font-size: 0.8125rem;
	}
	.deploy-manual > li + li {
		border-top: 1px solid var(--color-base-300);
	}
	.deploy-manual > li::before {
		content: counter(step);
		color: var(--bb-subtle);
		font-variant-numeric: tabular-nums;
	}
	.deploy-manual h3 {
		font-weight: 600;
	}
	.deploy-manual p {
		color: var(--bb-muted);
		overflow-wrap: anywhere;
	}
	@media (max-width: 767px) {
		.deploy-target {
			position: static;
		}
		.deploy-manual > li {
			grid-template-columns: 1.5rem minmax(0, 1fr);
		}
		.deploy-manual > li > :not(h3) {
			grid-column: 2;
		}
	}
</style>
