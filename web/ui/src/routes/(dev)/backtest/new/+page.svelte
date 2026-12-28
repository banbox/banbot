<script lang="ts">
	import { trapFocus } from '$lib/ui/a11y';
	import * as m from '$lib/paraglide/messages.js';
	import CodeMirror from '$lib/dev/CodeMirror.svelte';
	import { oneDark } from '@codemirror/theme-one-dark';
	import type { Extension } from '@codemirror/state';
	import { getContext, onMount, untrack } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageDraft } from '$lib/agent/context';
	import { registerFormPrefill } from '$lib/agent/uibus';
	import { page } from '$app/state';
	import { goto } from '$app/navigation';
	import { resolve } from '$app/paths';
	import { getApi, postApi, withData } from '$lib/netio';
	import { alerts } from '$lib/stores/alerts';
	import AllConfig from '$lib/dev/AllConfig.svelte';
	import Modal from '$lib/kline/Modal.svelte';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime';
	import { site } from '$lib/stores/site';
	import { clickCompile } from '$lib/dev/common';
	import { backtestSnapshot, rerunBacktest, submitGrid } from '$lib/backtest/api';
	import {
		dataSearch,
		dataSelection,
		researchEvidence,
		type DataSelection,
		type ResearchDraftSource
	} from '$lib/backtest/research';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtDateStr } from '$lib/dateutil';
	import FactorParameters from '$lib/backtest/FactorParameters.svelte';
	import {
		currentFactorDraft,
		type FactorDefinition,
		type FactorEdit,
		type FactorPolicy
	} from '$lib/backtest/factorParams';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, Notice, Tip } from '$lib/ui';

	let separateStrat = $state(false);
	// raw：代理包装后 CodeMirror 认不出 oneDark，浅色主题下会套上深色配色
	let theme: Extension | null = $state.raw(oneDark);
	let editor: CodeMirror | null = $state(null);
	let configDrawer = $state(false);
	let configReady = $state(false);
	let configFailed = $state(false);
	let showDuplicate = $state(false);
	let showCompile = $state(false);
	let disableMainBtn = $state(false);
	let dupMode = $state('');
	let activeTab = $state('');
	let tabs: Record<string, string> = $state({});
	const configText = $derived(tabs[activeTab] ?? '');
	let strats: string[] = $state([]);
	let searchQuery = $state('');
	type Inspection = {
		version: number;
		engines: string[];
		execution_mode: string;
		data_checked: boolean;
		data_check?: { code: string; message: string; messageZh: string };
		data_coverage?: (DataSelection & {
			pair: string;
			gaps?: [number, number][];
			unchecked?: boolean;
		})[];
		strategies: {
			engine: string;
			name: string;
			id: string;
			account: string;
			timeframe?: string;
			resolved?: Record<string, unknown>;
		}[];
		warnings: { code: string; message: string }[];
		origins: Record<string, { Source: string; Kind: string }>;
		effective_config: string;
	};
	let catalog = $state<{
		definitions: string[];
		portfolio_builders: string[];
		factor_strategies?: FactorDefinition[] | null;
	} | null>(null);
	let configRevision = $state(0);
	let factorsOpen = $state(false);
	let factorResult = $state<{
		revision: number;
		policies: FactorPolicy[] | null;
		error: string;
	} | null>(null);
	const currentFactors = $derived(factorResult?.revision === configRevision ? factorResult : null);
	let savingFactors = $state(false);
	let factorEditStale = $state(false);
	let inspection = $state<Inspection | null>(null);
	// data_check replaces the static "coverage not checked" warning
	const shownWarnings = $derived(
		(inspection?.warnings ?? []).filter(
			(warning) => !(inspection?.data_check && warning.code === 'data_not_checked')
		)
	);
	let checking = $state(false);
	let checkedDraft = $state('');
	let checkError = $state('');
	let sourceID = $state('');
	let sourceConfig = $state('');
	let sourceSeparate = $state(false);
	let submitting = $state(false);
	let useGrid = $state(false);
	let gridText = $state('');
	let draftNotice = $state('');
	let draftSource = $state<ResearchDraftSource>();
	const draftDate = (ms: number) => fmtDateStr(ms, 'YYYY-MM-DD HH:mm:ss.SSS', $displayTimezone);
	const changes = $derived.by(() => {
		if (!sourceConfig || configText === sourceConfig) return null;
		const before = sourceConfig.split('\n');
		const after = configText.split('\n');
		let start = 0;
		while (start < before.length && start < after.length && before[start] === after[start]) start++;
		let end = 0;
		while (
			end < before.length - start &&
			end < after.length - start &&
			before[before.length - end - 1] === after[after.length - end - 1]
		)
			end++;
		return {
			before: before.slice(start, before.length - end),
			after: after.slice(start, after.length - end)
		};
	});
	const currentDraft = $derived(JSON.stringify(tabs));

	let filteredStrats: string[] = $derived.by(() => {
		if (!searchQuery) return strats;
		return strats.filter((strat) => strat.toLowerCase().includes(searchQuery.toLowerCase()));
	});

	onMount(async () => {
		sourceID = page.url.searchParams.get('from') || '';
		const optimization = page.url.searchParams.get('optimization');
		const trial = page.url.searchParams.get('trial');
		const range = dataSelection(page.url.searchParams);
		const paths = ['@config.yml', '@config.local.yml'];
		const [stratRsp, catalogRsp, rsp] = await Promise.all([
			getApi('/dev/available_strats'),
			getApi('/dev/strategy_catalog'),
			sourceID
				? backtestSnapshot(sourceID, true)
				: optimization && trial
					? withData(getApi('/dev/opt_trial_draft', { id: optimization, trial }))
					: range
						? withData(postApi('/dev/bt_data_draft', { paths, ...range }))
						: getApi('/dev/texts', { paths })
		]);
		if (stratRsp.code === 200) strats = stratRsp.strategies ?? [];
		else alerts.error(stratRsp.msg || 'load strats failed');
		if (catalogRsp.code === 200 && catalogRsp.data?.version === 1) catalog = catalogRsp.data;
		if (rsp.code != 200) {
			configFailed = true;
			alerts.error(rsp.msg || 'load config failed');
			return;
		}
		if (sourceID || (optimization && trial) || range) {
			sourceConfig = rsp.data.config;
			sourceSeparate = rsp.data.separate === true;
			draftSource = rsp.data.source;
			if (rsp.data.legacy) draftNotice = m.research_trial_legacy();
			if (range && !sourceID && !(optimization && trial)) draftNotice = m.research_data_draft();
			separateStrat = sourceSeparate;
			tabs = { 'config.yml': sourceConfig };
			pickTab('config.yml');
			configReady = true;
			return;
		}
		paths.forEach((p) => {
			if (rsp.files?.[p]) {
				activeTab = p.substring(1);
				tabs[activeTab] = rsp.files[p];
			}
		});
		pickTab(activeTab);
		configReady = true;
	});

	function pickTab(tab: string) {
		activeTab = tab;
		if (tab) editor?.setValue(tab, tabs[tab]);
	}

	// The assistant sees a bounded summary of the unsaved YAML and may fill the
	// open tab with a draft. It never runs or submits: the user reviews first.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({ draft: pageDraft('backtest_yaml', configText) });
		return () => setAgentContext?.({});
	});
	$effect(() =>
		registerFormPrefill('backtest_new', (fields) => {
			const yaml = fields.yaml;
			const tab = activeTab || (Object.keys(tabs)[0] ?? '');
			if (
				typeof yaml !== 'string' ||
				!yaml.trim() ||
				!tab ||
				Object.keys(fields).some((key) => key !== 'yaml')
			) {
				return {
					applied: false,
					reason: 'invalid_fields',
					detail: 'expected a yaml string for an open config tab'
				};
			}
			tabs[tab] = yaml;
			configRevision++;
			pickTab(tab);
			return { applied: true, detail: `draft written to ${tab}` };
		})
	);

	function onTextChange(value: string, tab?: string) {
		if (!tab || tabs[tab] === value) return;
		tabs[tab] = value;
		configRevision++;
	}

	function editorConfigs() {
		const configs: Record<string, string> = {};
		const paths = Object.keys(tabs).map((key) => `@${key}`);
		for (const key of Object.keys(tabs)) configs[`@${key}`] = tabs[key];
		return { configs, paths };
	}

	$effect(() => {
		if (!factorsOpen || !configReady || !Array.isArray(catalog?.factor_strategies)) return;
		const revision = configRevision;
		if (untrack(() => factorResult?.revision === revision)) return;
		let active = true;
		const timer = setTimeout(async () => {
			if (!factorsOpen || revision !== configRevision) return;
			const request = editorConfigs();
			const rsp = await postApi('/dev/factor_params_draft', request);
			if (!active || !factorsOpen || revision !== configRevision) return;
			const draft =
				rsp.code === 200 ? currentFactorDraft(rsp, revision, configRevision, request.paths) : null;
			factorResult = {
				revision,
				policies: draft?.policies ?? null,
				error: draft ? '' : factorDraftError(rsp.code, rsp.msg)
			};
		}, 300);
		return () => {
			active = false;
			clearTimeout(timer);
		};
	});

	function factorDraftError(code: number, message?: string) {
		if (code === 404 || code === 503) return m.factor_params_unavailable();
		return message || m.factor_params_failed();
	}

	async function editFactorParams(edit: FactorEdit) {
		if (savingFactors || !currentFactors?.policies) return false;
		const revision = configRevision;
		savingFactors = true;
		factorEditStale = false;
		const request = editorConfigs();
		const rsp = await postApi('/dev/factor_params_draft', { ...request, ...edit });
		savingFactors = false;
		if (revision !== configRevision) {
			factorEditStale = true;
			return false;
		}
		const draft =
			rsp.code === 200
				? currentFactorDraft(rsp, revision, configRevision, request.paths, true)
				: null;
		if (!draft || draft.config === undefined) {
			factorResult = {
				revision,
				policies: currentFactors.policies,
				error: factorDraftError(rsp.code, rsp.msg)
			};
			return false;
		}
		const tab = draft.path.slice(1);
		if (tab in tabs) tabs[tab] = draft.config;
		else tabs = { [tab]: draft.config, ...tabs };
		if (!activeTab || activeTab === tab) pickTab(tab);
		factorResult = { revision: ++configRevision, policies: draft.policies, error: '' };
		return true;
	}

	async function checkConfig() {
		const draft = currentDraft;
		checking = true;
		checkError = '';
		inspection = null;
		const rsp = await withData(postApi('/dev/backtest_preflight', editorConfigs()));
		checking = false;
		if (draft !== currentDraft) {
			checkError = m.preflight_stale();
			return;
		}
		if (rsp.code !== 200) {
			checkError =
				rsp.code === 404 || rsp.code === 503
					? m.preflight_unavailable()
					: rsp.msg || 'Configuration check failed';
			return;
		}
		if (rsp.data?.version !== 1) {
			checkError = m.preflight_unavailable();
			return;
		}
		inspection = rsp.data;
		checkedDraft = draft;
	}

	async function startBacktest() {
		if (submitting || savingFactors) return;
		if (!configText) {
			alerts.error('config is empty');
			return;
		}

		const { configs, paths } = editorConfigs();
		let grid: unknown;
		if (useGrid) {
			try {
				grid = JSON.parse(gridText);
			} catch {
				alerts.error(m.bt_invalid_grid());
				return;
			}
			if (!grid || typeof grid !== 'object' || Array.isArray(grid)) {
				alerts.error(m.bt_invalid_grid());
				return;
			}
		}
		submitting = true;
		const rsp = useGrid
			? await submitGrid({ configs, paths, separate: separateStrat, grid })
			: sourceID && sourceConfig === configText && sourceSeparate === separateStrat
				? await rerunBacktest(sourceID)
				: await postApi('/dev/run_backtest', {
						separate: separateStrat,
						configs: configs,
						paths: paths,
						dupMode: dupMode
					});
		submitting = false;
		if (rsp.code >= 400 && rsp.msg && rsp.msg.indexOf('already_exist') >= 0) {
			showDuplicate = true;
			return;
		}

		if (rsp.code === 200) {
			alerts.success(m.add_bt_ok());
			await goto(localizeHref('/backtest'));
		} else {
			console.error('run backtest fail', rsp);
			alerts.error(rsp.msg || 'run backtest fail');
		}
	}

	async function clickDuplicate(type: string) {
		showDuplicate = false;
		if (type === 'backup_start') {
			dupMode = 'backup';
		} else if (type === 'overwrite_start') {
			dupMode = 'overwrite';
		} else {
			return;
		}
		startBacktest();
	}

	async function clickBacktest() {
		if ($site.dirtyBin) {
			showCompile = true;
		} else {
			await startBacktest();
		}
	}

	async function clickCompileOrNot(choose: string) {
		showCompile = false;
		if (choose == 'compile') {
			disableMainBtn = true;
			await clickCompile();
			disableMainBtn = false;
		} else if (choose == 'just_backtest') {
			$site.dirtyBin = false;
			await startBacktest();
		}
	}

	async function copyToClipboard(text: string) {
		await navigator.clipboard.writeText(text);
		alerts.success(m.copied());
	}
</script>

<svelte:head><title>{m.run_backtest()} · Banbot</title></svelte:head>

<Modal
	title={m.duplicate_backtest()}
	buttons={['backup_start', 'overwrite_start', 'cancel']}
	show={showDuplicate}
	click={clickDuplicate}
	center={true}
	width={600}
>
	{m.backtest_duplicate_info()}
</Modal>

<Modal
	title={m.confirm()}
	buttons={['compile', 'just_backtest', 'cancel']}
	show={showCompile}
	click={clickCompileOrNot}
	center={true}
	width={400}
>
	{m.build_for_backtest()}
</Modal>

<div class="drawer drawer-end">
	<input
		id="config-drawer"
		type="checkbox"
		class="drawer-toggle"
		tabindex="-1"
		aria-hidden="true"
		bind:checked={configDrawer}
	/>
	<div class="drawer-content min-w-0">
		<div class="bb-page bb-page-wide">
			<PageHeader
				title={m.run_backtest()}
				backHref={localizeHref('/backtest')}
				backLabel={m.backtest_history()}
			>
				{#snippet actions()}
					<button
						type="button"
						class="btn btn-sm btn-ghost"
						aria-haspopup="dialog"
						aria-expanded={configDrawer}
						onclick={() => (configDrawer = true)}
						><Icon name="book" class="size-4" />{m.full_config()}</button
					>
				{/snippet}
			</PageHeader>

			{#if draftNotice || draftSource}
				<Notice tone="info" compact title={m.bt_new_draft_source()}>
					{#if draftNotice}<p role="status">{draftNotice}</p>{/if}
					{#if draftSource}
						<dl class="bb-dl" class:mt-2={!!draftNotice}>
							{#if draftSource.task_id}
								<dt>
									<a
										class="link link-primary"
										href={localizeHref(`${resolve('/(dev)/tasks')}?id=${draftSource.task_id}`)}
										>{m.research_source_task({ id: String(draftSource.task_id) })}</a
									>
								</dt>
								<dd class="font-mono text-xs">{draftSource.trial_id}</dd>
							{/if}
							<dt>{m.time_range()}</dt>
							<dd>{draftDate(draftSource.start_ms)} – {draftDate(draftSource.end_ms)}</dd>
							<dt>{m.bt_data_source()}</dt>
							<dd>
								{[
									researchEvidence(draftSource.data_source),
									draftSource.pair,
									draftSource.timeframe
								]
									.filter(Boolean)
									.join(' · ') || '-'}
							</dd>
						</dl>
					{/if}
				</Notice>
			{/if}

			<div class="grid items-start gap-4 lg:grid-cols-[minmax(0,1fr)_17rem]">
				<div class="flex min-w-0 flex-col gap-4">
					<Panel title={m.bt_new_config()} flush>
						{#snippet actions()}
							<div
								class="tabs tabs-border tabs-sm"
								role="radiogroup"
								aria-label={m.bt_new_config()}
							>
								{#each Object.keys(tabs) as tab (tab)}
									<input
										type="radio"
										name="bt-config-file"
										class="tab"
										aria-label={tab}
										checked={activeTab === tab}
										onclick={() => pickTab(tab)}
									/>
								{/each}
							</div>
						{/snippet}
						<div class="relative h-[min(36rem,60vh)] min-h-64 resize-y overflow-auto">
							<CodeMirror
								bind:this={editor}
								change={onTextChange}
								{theme}
								editable={configReady}
								debounce_msecs={0}
								class="h-full overflow-hidden"
							/>
							{#if configFailed}
								<p
									class="absolute inset-x-0 top-0 flex items-start gap-2 bg-base-100 px-4 py-3 text-[0.8125rem] text-error"
									role="alert"
								>
									<Icon name="alert" class="mt-0.5 size-4 shrink-0" />{m.bt_new_config_failed()}
								</p>
							{:else if !configReady}
								<p
									class="bb-muted absolute inset-x-0 top-0 flex items-center gap-2 bg-base-100 px-4 py-3 text-[0.8125rem]"
									role="status"
								>
									<span class="loading loading-spinner loading-xs" aria-hidden="true"
									></span>{m.loading()}
								</p>
							{/if}
						</div>
						<div
							class="bb-muted flex flex-wrap items-center gap-x-4 gap-y-2 border-t border-base-300 px-4 py-2 text-xs"
						>
							<span class="inline-flex items-center gap-1"
								>{sourceID
									? m.bt_source_config({ id: sourceID })
									: activeTab === 'config.local.yml'
										? m.local_config_desc()
										: m.global_config_desc()}</span
							>
							<span class="basis-full">{m.ux19_bt_fields()}</span>
						</div>
						<div class="flex flex-col gap-2 border-t border-base-300 px-4 py-2 text-[0.8125rem]">
							<div class="flex flex-wrap gap-x-8 gap-y-2">
								<label class="flex cursor-pointer items-center gap-2" title={m.bt_separate_hint()}
									><input
										type="checkbox"
										class="checkbox checkbox-sm"
										bind:checked={separateStrat}
									/>
									{m.bt_separate_policies()}</label
								>
								<label class="flex cursor-pointer items-center gap-2" title={m.bt_grid_hint()}
									><input type="checkbox" class="checkbox checkbox-sm" bind:checked={useGrid} />
									{m.bt_run_grid()}</label
								>
							</div>
							{#if useGrid}
								<label class="flex flex-col gap-1">
									<span class="bb-muted inline-flex items-center gap-1"
										>{m.bt_grid_parameters()}<Tip text={m.bt_grid_limit()} /></span
									>
									<textarea
										class="textarea w-full font-mono text-xs"
										rows="4"
										bind:value={gridText}
										title={m.bt_grid_limit()}
										placeholder={'{"lookback": [10, 20], "threshold": [0.2, 0.4]}'}
									></textarea>
								</label>
							{/if}
						</div>
						{#if changes || (sourceConfig && separateStrat !== sourceSeparate)}
							<details class="border-t border-base-300 px-4 py-2 text-[0.8125rem]" open>
								<summary class="cursor-pointer font-medium"
									>{m.bt_config_changes()}{#if changes}<span
											class="bb-subtle ml-2 font-normal tabular-nums"
											>+{changes.after.length} / -{changes.before.length}</span
										>{/if}</summary
								>
								{#if sourceConfig && separateStrat !== sourceSeparate}
									<p class="mt-2 flex flex-wrap items-center gap-1.5">
										{m.bt_separate_policies()}:
										<span class="bb-muted">{sourceSeparate ? m.yes() : m.no()}</span>
										<Icon name="arrow-right" class="size-3.5" />
										<span class="font-medium">{separateStrat ? m.yes() : m.no()}</span>
									</p>
								{/if}
								{#if changes}
									<div
										class="mt-2 max-h-64 overflow-auto rounded bg-base-200 p-2 font-mono text-xs whitespace-pre-wrap break-all"
									>
										{#each changes.before as line, _i (_i)}<div class="text-error">
												- {line}
											</div>{/each}
										{#each changes.after as line, _i (_i)}<div class="text-success">
												+ {line}
											</div>{/each}
									</div>
								{/if}
							</details>
						{/if}
					</Panel>

					{#if configReady && Array.isArray(catalog?.factor_strategies)}
						<details class="bb-panel overflow-hidden" bind:open={factorsOpen}>
							<summary
								class="flex min-h-11 cursor-pointer items-center gap-2 px-4 text-sm font-semibold"
							>
								<Icon
									name={factorsOpen ? 'chevron-down' : 'chevron-right'}
									class="size-3.5"
								/>{m.factor_params_title()}
							</summary>
							<div class="border-t border-base-300">
								<FactorParameters
									definitions={catalog.factor_strategies}
									policies={currentFactors?.policies ?? null}
									loading={!currentFactors}
									saving={savingFactors}
									error={currentFactors?.error || (factorEditStale ? m.factor_params_stale() : '')}
									edit={editFactorParams}
								/>
							</div>
						</details>
					{/if}

					<section class="bb-panel" aria-label={m.preflight_static()}>
						<div class="bb-panel-head">
							<h2 class="bb-panel-title">
								{m.preflight_static()}<Tip text={m.catalog_factor_hint()} />
							</h2>
							<div class="bb-toolbar">
								{#if inspection && checkedDraft === currentDraft}
									{@const gapCount = (inspection.data_coverage ?? []).reduce(
										(sum, row) => sum + (row.gaps?.length ?? 0),
										0
									)}
									{#if gapCount}<span class="badge badge-sm badge-soft badge-warning"
											>{m.bt_preflight_gaps({ count: gapCount })}</span
										>{/if}
									{#if shownWarnings.length}<span class="badge badge-sm badge-soft badge-warning"
											>{m.bt_preflight_warnings({ count: shownWarnings.length })}</span
										>{/if}
									<span class="badge badge-sm badge-soft badge-success" role="status"
										><Icon name="check" class="size-3" />{m.preflight_passed()}</span
									>
								{:else if inspection}
									<span class="badge badge-sm badge-soft badge-warning" role="status"
										>{m.preflight_stale()}</span
									>
								{/if}
								<button class="btn btn-sm" disabled={checking} onclick={checkConfig}>
									{#if checking}<span class="loading loading-spinner loading-xs" aria-hidden="true"
										></span>{:else}<Icon name="clipboard-check" class="size-4" />{/if}
									{checking ? m.bt_checking() : m.preflight_check()}
								</button>
							</div>
						</div>
						<div class="bb-panel-body flex flex-col gap-3 text-[0.8125rem]">
							{#if checkError}<p class="text-error" role="alert">{checkError}</p>{/if}
							{#if !inspection && !checkError}<p class="bb-muted">{m.bt_preflight_empty()}</p>{/if}
							{#if shownWarnings.length && checkedDraft === currentDraft}
								<ul class="flex flex-col gap-1">
									{#each shownWarnings as warning, warnIndex (warnIndex)}
										<li class="text-warning">
											<span class="font-mono text-xs">{warning.code}</span> · {warning.message}
										</li>
									{/each}
								</ul>
							{/if}
							{#if inspection && checkedDraft === currentDraft}
								<div class="flex flex-wrap gap-2">
									{#each inspection.engines as engine (engine)}<span
											class="badge badge-sm badge-ghost">{engine}</span
										>{/each}
									{#if inspection.execution_mode}<span class="badge badge-sm badge-ghost"
											>{inspection.execution_mode}</span
										>{/if}
								</div>
								<div class="flex flex-col gap-1 border-t border-base-300 pt-3">
									<h3 class="text-xs font-semibold">{m.research_coverage()}</h3>
									{#if inspection.data_check}<p
											class:text-warning={inspection.data_check.code !== 'data_coverage_complete'}
											class:bb-muted={inspection.data_check.code === 'data_coverage_complete'}
										>
											{getLocale().startsWith('zh')
												? inspection.data_check.messageZh
												: inspection.data_check.message}
										</p>{/if}
									{#each inspection.data_coverage ?? [] as row (`${row.pair}:${row.timeframe}`)}
										{#if row.gaps?.length}
											<details>
												<summary class="cursor-pointer"
													>{row.pair} · {row.timeframe} ·
													<span class="text-warning">{row.gaps.length}</span></summary
												>
												<ul class="mt-1 ml-4 flex flex-col gap-1">
													{#each row.gaps as [start, end] (start)}
														<li class="tabular-nums">
															{fmtDateStr(start, undefined, $displayTimezone)} – {fmtDateStr(
																end,
																undefined,
																$displayTimezone
															)}
															<a
																class="link link-primary ml-2"
																href={localizeHref(
																	`/data/item?id=${row.sid}&download=1&${dataSearch({
																		sid: row.sid,
																		timeframe: row.timeframe,
																		start_ms: start,
																		end_ms: end
																	})}`
																)}>{m.research_gap()}</a
															>
														</li>
													{/each}
												</ul>
											</details>
										{:else if row.unchecked}
											<p class="bb-muted">{row.pair} · {row.timeframe} · -</p>
										{/if}
									{/each}
								</div>
								<div class="overflow-x-auto rounded border border-base-300">
									<table class="table table-sm">
										<thead
											><tr
												><th>{m.result_engine()}</th><th>{m.result_strategy_id()}</th><th
													>{m.result_account_id()}</th
												><th>{m.timeframe()}</th></tr
											></thead
										>
										<tbody
											>{#each inspection.strategies as strategy, strategyIndex (strategyIndex)}
												<tr
													><td>{strategy.engine}</td><td class="break-all">{strategy.id}</td><td
														>{strategy.account || '-'}</td
													><td>{strategy.timeframe || '-'}</td></tr
												>
											{/each}</tbody
										>
									</table>
								</div>
								<details>
									<summary class="cursor-pointer">{m.preflight_resolved()}</summary>
									<pre
										class="mt-2 max-h-80 overflow-auto rounded bg-base-200 p-3 text-xs">{JSON.stringify(
											inspection.strategies,
											null,
											2
										)}</pre>
								</details>
								<details>
									<summary class="cursor-pointer">{m.preflight_origins()}</summary>
									<div class="mt-2 max-h-80 overflow-auto rounded border border-base-300">
										<table class="table table-xs">
											<tbody>
												{#each Object.entries(inspection.origins) as [field, origin] (field)}<tr
														><td class="font-mono">{field}</td><td>{origin.Kind}</td><td
															class="break-all">{origin.Source}</td
														></tr
													>{/each}
											</tbody>
										</table>
									</div>
								</details>
								<details>
									<summary class="cursor-pointer">{m.preflight_effective()}</summary>
									<pre
										class="mt-2 max-h-96 overflow-auto rounded bg-base-200 p-3 text-xs">{inspection.effective_config}</pre>
								</details>
							{/if}
						</div>
					</section>
				</div>

				<!-- 可用策略与因子：点击复制名称 -->
				<aside
					class="bb-panel order-last min-w-0 lg:sticky lg:top-[calc(var(--bb-topbar-h)+1rem)] lg:max-h-[calc(100dvh-var(--bb-topbar-h)-6rem)] lg:overflow-y-auto"
				>
					<div class="bb-panel-head">
						<h2 class="bb-panel-title">
							{m.bt_new_reference()}<Tip text={m.bt_new_reference_hint()} />
						</h2>
					</div>
					<div class="flex flex-col gap-3 p-3 text-[0.8125rem]">
						<div>
							<h3 class="bb-muted mb-1 text-xs font-semibold">
								{m.registered_strats()}
								<span class="bb-subtle font-normal tabular-nums">{filteredStrats.length}</span>
							</h3>
							<input
								type="search"
								placeholder={m.bt_new_search()}
								aria-label={m.bt_new_search()}
								class="input input-sm mb-1 w-full"
								bind:value={searchQuery}
							/>
							<ul class="max-h-48 overflow-y-auto">
								{#each filteredStrats as strat, _i (_i)}
									<li>
										<button
											class="copy-item"
											title={m.copy()}
											onclick={() => copyToClipboard(strat)}
										>
											<span class="truncate">{strat}</span><Icon
												name="doc-copy"
												class="copy-icon size-3.5"
											/>
										</button>
									</li>
								{:else}
									<li class="bb-subtle px-2 py-1 text-xs">{m.bt_new_no_match()}</li>
								{/each}
							</ul>
						</div>
						{#if catalog}
							<div class="border-t border-base-300 pt-3">
								<h3 class="bb-muted mb-1 text-xs font-semibold">{m.catalog_definitions()}</h3>
								<ul class="max-h-48 overflow-y-auto">
									{#each catalog.definitions as definition (definition)}
										<li>
											<button
												class="copy-item"
												title={m.copy()}
												onclick={() => copyToClipboard(definition)}
											>
												<span class="truncate">{definition}</span><Icon
													name="doc-copy"
													class="copy-icon size-3.5"
												/>
											</button>
										</li>
									{/each}
								</ul>
							</div>
							<div class="border-t border-base-300 pt-3">
								<h3 class="bb-muted mb-1 text-xs font-semibold">{m.catalog_builders()}</h3>
								<ul class="max-h-48 overflow-y-auto">
									{#each catalog.portfolio_builders as builder (builder)}
										<li>
											<button
												class="copy-item"
												title={m.copy()}
												onclick={() => copyToClipboard(builder)}
											>
												<span class="truncate">{builder}</span><Icon
													name="doc-copy"
													class="copy-icon size-3.5"
												/>
											</button>
										</li>
									{/each}
								</ul>
							</div>
						{/if}
					</div>
				</aside>
			</div>

			<div class="submit-bar">
				<a class="btn btn-sm btn-ghost" href={localizeHref('/backtest')}>{m.cancel()}</a>
				<button
					class="btn btn-sm btn-primary min-w-32"
					disabled={disableMainBtn || submitting || savingFactors || !configText}
					onclick={clickBacktest}
				>
					{#if submitting}<span class="loading loading-spinner loading-xs" aria-hidden="true"
						></span>{:else}<Icon name="play" class="size-4" />{/if}
					{useGrid ? m.bt_run_grid_batch() : m.start_backtest()}
				</button>
			</div>
		</div>
	</div>

	<div class="drawer-side z-40">
		<label for="config-drawer" aria-hidden="true" class="drawer-overlay"></label>
		<div
			class="min-h-full w-full max-w-3xl border-l border-base-300 bg-base-100 p-4 md:w-2/3"
			role="dialog"
			aria-modal="true"
			aria-label={m.full_config()}
			use:trapFocus={{ active: configDrawer, onEscape: () => (configDrawer = false) }}
		>
			<div class="mb-2 flex justify-end">
				<button
					type="button"
					class="btn btn-sm btn-ghost btn-square"
					aria-label={m.close()}
					title={m.close()}
					onclick={() => (configDrawer = false)}><Icon name="x" class="size-4" /></button
				>
			</div>
			<AllConfig />
		</div>
	</div>
</div>

<style>
	.copy-item {
		display: flex;
		align-items: center;
		justify-content: space-between;
		gap: 0.5rem;
		width: 100%;
		padding: 0.25rem 0.5rem;
		border-radius: 0.25rem;
		text-align: left;
		cursor: pointer;
		transition: background-color 150ms var(--bb-ease);
	}
	.copy-item:hover {
		background: var(--bb-hover);
	}
	.copy-item :global(.copy-icon) {
		flex-shrink: 0;
		color: var(--bb-subtle);
		opacity: 0;
		transition: opacity 150ms var(--bb-ease);
	}
	.copy-item:hover :global(.copy-icon),
	.copy-item:focus-visible :global(.copy-icon) {
		opacity: 1;
	}
	.submit-bar {
		position: sticky;
		bottom: 0;
		z-index: 5;
		display: flex;
		justify-content: flex-end;
		align-items: center;
		gap: 0.5rem;
		margin-inline: calc(var(--bb-page-px, 1.5rem) * -1);
		margin-bottom: -2.5rem;
		padding: 0.625rem var(--bb-page-px, 1.5rem);
		border-top: 1px solid var(--color-base-300);
		background: var(--color-base-100);
	}
	@media (max-width: 767px) {
		.submit-bar {
			margin-bottom: -2rem;
		}
	}
</style>
