<script lang="ts">
	import { fmtTime } from '$lib/dateutil';
	import { fmtNum } from '$lib/format';
	import { getContext, onMount, tick } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageSelection, pageDraft } from '$lib/agent/context';
	import { mapOptimizePrefill, optimizeSummary } from '$lib/agent/prefill';
	import PrefillNote from '$lib/agent/PrefillNote.svelte';
	import { registerFocusTarget, registerFormPrefill } from '$lib/agent/uibus';
	import { browser } from '$app/env';
	import { goto } from '$app/navigation';
	import { PageHeader, Panel, EmptyState, Tip, Trunc, CopyButton } from '$lib/ui';
	import { page as route } from '$app/state';
	import { resolve } from '$app/paths';
	import Icon from '$lib/Icon.svelte';
	import { getApi, withData } from '$lib/netio';
	import { displayTimezone } from '$lib/stores/timezone';
	import * as m from '$lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime.js';
	import {
		researchEvidence,
		researchTaskID,
		trialSearch,
		type ResearchDraftSource
	} from '$lib/backtest/research';
	import RunProvenance from '$lib/backtest/RunProvenance.svelte';
	import { trialWindows } from '$lib/backtest/provenance';
	import {
		cancelRun,
		getOptions,
		getStrategies,
		getTrialDetail,
		getTrials,
		listTasks,
		submitRun,
		type Metric,
		type Metrics,
		type Parameter,
		type Request,
		type Results,
		type Task,
		type Trial
	} from '$lib/optimize/api';

	let strategies = $state<string[]>([]);
	let samplers = $state<string[]>([]);
	let pickers = $state<string[]>([]);
	let strategy = $state('');
	let sampler = $state('bayes');
	let picker = $state('good3');
	let rounds = $state(30);
	let concurrency = $state(1);
	let rolling = $state(false);
	let review = $state('3y');
	let run = $state('6M');
	let configText = $state('');
	const draftRequest = $derived(browser ? route.url.searchParams.get('from_backtest') : null);
	let previousDraftRequest: string | null = null;
	let draftSource = $state<ResearchDraftSource>();
	let draftError = $state('');
	const draftLoading = $derived(draftRequest !== null && !draftSource && !draftError);
	const draftReady = $derived(
		draftRequest === null ||
			(draftSource?.task_id === researchTaskID(draftRequest) && configText.trim() !== '')
	);
	let nextParameter = 0;
	let parameters = $state<{ id: number; name: string; min: string; max: string; values: string }[]>(
		[]
	);
	let tasks = $state<Task[]>([]);
	let result = $state<Results | null>(null);
	let activeID = $state<number>();
	let selected = $state<Trial>();
	let detail = $state<Record<string, unknown>>();
	let detailElement = $state<HTMLElement>();
	let detailError = $state('');
	let error = $state('');
	let taskError = $state('');
	let submitting = $state(false);
	let cancelling = $state(false);
	let loading = $state(true);
	let polling = false;
	let group = $state('');
	let windowStart = $state('');
	let status = $state('');
	let sort = $state<'score' | Metric>('score');
	let metric = $state<Metric>('return');
	let page = $state(0);
	let xChoice = $state('');
	let yChoice = $state('');
	let fixed = $state<Record<string, string>>({});
	const pageSize = 40;
	const heatPageSize = 20;
	let xPage = $state(0);
	let yPage = $state(0);

	const groups = $derived([...new Set(result?.trials.map((trial) => trial.group))]);
	const selectedWindows = $derived(
		selected && result ? trialWindows(selected, result.windows) : {}
	);
	const windows = $derived(
		[...new Set(result?.trials.map((trial) => trial.start_ms))].sort((a, b) => a - b)
	);
	const windowTrials = $derived(
		(result?.trials ?? []).filter((trial) => !windowStart || trial.start_ms === Number(windowStart))
	);
	const filtered = $derived(
		windowTrials
			.filter((trial) => (!group || trial.group === group) && (!status || trial.status === status))
			.toSorted((a, b) => {
				const value = (trial: Trial) => (sort === 'score' ? trial.score : trial.metrics?.[sort]);
				if (sort === 'drawdown') return (value(a) ?? Infinity) - (value(b) ?? Infinity);
				return (value(b) ?? -Infinity) - (value(a) ?? -Infinity);
			})
	);
	// 最优试验：每个策略组、每个训练窗口内得分最高的完成试验
	const bestIDs = $derived.by(() => {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch value inside a pure computation, not reactive state
		const scopes = new Map<string, Trial>();
		for (const trial of result?.trials ?? []) {
			if (trial.status !== 'ok' || trial.score == null) continue;
			const key = `${trial.group}\n${trial.start_ms}`;
			const current = scopes.get(key);
			if (!current || trial.score > (current.score ?? -Infinity)) scopes.set(key, trial);
		}
		return new Set([...scopes.values()].map((trial) => trial.id));
	});
	// 当前筛选范围内的最优试验，用于摘要与「用最优参数回测」
	const best = $derived(
		filtered.reduce<Trial | undefined>(
			(top, trial) =>
				bestIDs.has(trial.id) && (!top || (trial.score ?? -Infinity) > (top.score ?? -Infinity))
					? trial
					: top,
			undefined
		)
	);
	const okCount = $derived(result?.trials.filter((trial) => trial.status === 'ok').length ?? 0);
	const heatGroup = $derived(group || groups[0]);
	const heatWindow = $derived(windowStart || String(windows[0]));
	const heatTrials = $derived(
		windowTrials.filter(
			(trial) => trial.group === heatGroup && trial.start_ms === Number(heatWindow)
		)
	);
	const dimensions = $derived(
		[...new Set(heatTrials.flatMap((trial) => Object.keys(trial.params)))].sort()
	);
	const xAxis = $derived(dimensions.includes(xChoice) ? xChoice : dimensions[0]);
	const yAxis = $derived(
		dimensions.includes(yChoice) && yChoice !== xAxis
			? yChoice
			: dimensions.find((name) => name !== xAxis)
	);
	const remaining = $derived(dimensions.filter((name) => name !== xAxis && name !== yAxis));
	const values = $derived(
		Object.fromEntries(
			dimensions.map((name) => [
				name,
				[
					...new Set(
						heatTrials.flatMap((row) => (row.params[name] === undefined ? [] : [row.params[name]]))
					)
				].sort((a, b) => a - b)
			])
		)
	);
	const cells = $derived.by(() => {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch value inside a pure computation, not reactive state
		const result = new Map<string, Trial>();
		if (!xAxis || !yAxis) return result;
		for (const trial of heatTrials) {
			if (!remaining.every((name) => trial.params[name] === Number(fixed[name] ?? values[name][0])))
				continue;
			if (trial.params[xAxis] === undefined || trial.params[yAxis] === undefined) continue;
			const key = `${trial.params[xAxis]} / ${trial.params[yAxis]}`;
			const current = result.get(key);
			if (!current || (trial.score ?? -Infinity) > (current.score ?? -Infinity))
				result.set(key, trial);
		}
		return result;
	});
	const heatRange = $derived.by(() => {
		let min = Infinity;
		let max = -Infinity;
		for (const trial of cells.values()) {
			const value = trial.metrics?.[metric];
			if (trial.status !== 'ok' || value == null) continue;
			min = Math.min(min, value);
			max = Math.max(max, value);
		}
		return { min, max };
	});

	const taskStatus = (code: number) =>
		[m.opt_queued, m.opt_running, m.opt_done, m.opt_failed, m.opt_cancelled, m.task_interrupted][
			code - 1
		]?.() ?? '';
	const taskTone = (code: number) =>
		['', 'badge-info', 'badge-success', 'badge-error', '', 'badge-warning'][code - 1] ?? '';
	const trialStatus = (status: Trial['status']) =>
		({ ok: m.opt_ok, failed: m.opt_failed, insufficient: m.opt_insufficient })[status]();
	const metricLabels = {
		return: m.opt_return,
		drawdown: m.opt_drawdown,
		orders: m.opt_orders,
		steady: m.steady_score,
		sharpe: m.opt_sharpe
	};
	const metrics: Metric[] = ['return', 'drawdown', 'orders', 'steady', 'sharpe'];
	const number = (value: number | null | undefined, digits = 2) =>
		value == null ? '-' : fmtNum(value, { digits });
	const date = (ms: number) => fmtTime(ms, $displayTimezone);
	const params = (entries: Record<string, number>) =>
		Object.entries(entries)
			.sort(([a], [b]) => a.localeCompare(b))
			.map(([name, value]) => `${name}=${number(value, 8)}`)
			.join(', ');

	onMount(() => {
		let mounted = true;
		void Promise.all([getOptions(), getStrategies()]).then(([options, names]) => {
			if (!mounted) return;
			if (options.data) ({ samplers, pickers } = options.data);
			if (names.data) strategies = names.data;
			if (options.code !== 200) error = options.msg ?? '';
			else if (names.code !== 200) error = names.msg ?? '';
		});
		void refresh();
		const timer = setInterval(() => void refresh(), 1500);
		return () => {
			mounted = false;
			clearInterval(timer);
		};
	});

	$effect(() => {
		const id = Number(route.url.searchParams.get('id'));
		if (Number.isSafeInteger(id) && id > 0) void selectTask(id);
	});

	$effect(() => {
		const request = draftRequest;
		if (previousDraftRequest !== null || request !== null) configText = '';
		previousDraftRequest = request;
		draftSource = undefined;
		draftError = '';
		if (request === null) return;
		const id = researchTaskID(request);
		if (id === null) {
			draftError = m.bt_request_failed();
			return;
		}
		strategy = '';
		let current = true;
		void withData(getApi('/dev/bt_optimize_draft', { task_id: id })).then((response) => {
			if (!current) return;
			if (response.code !== 200 || response.data?.source?.task_id !== id || !response.data.config) {
				draftError = response.msg || m.bt_request_failed();
				return;
			}
			configText = response.data.config;
			draftSource = response.data.source;
		});
		return () => {
			current = false;
		};
	});

	async function refresh() {
		if (polling) return;
		polling = true;
		try {
			const response = await listTasks();
			loading = false;
			if (response.code !== 200 || !response.data) {
				taskError = response.msg ?? '';
				return;
			}
			tasks = response.data;
			if (!activeID && tasks.length) await selectTask(tasks[0].id);
			else if (activeID && (!result || result.task.status <= 2)) await loadTask(activeID);
		} finally {
			polling = false;
		}
	}

	async function loadTask(id: number) {
		const response = await getTrials(id);
		if (activeID !== id) return;
		if (response.code === 200 && response.data) result = response.data;
		taskError = response.code === 200 ? '' : (response.msg ?? '');
	}

	async function selectTask(id: number) {
		activeID = id;
		result = null;
		selected = undefined;
		group = windowStart = status = xChoice = yChoice = '';
		resetFilters();
		await loadTask(id);
	}

	function resetFilters() {
		fixed = {};
		page = xPage = yPage = 0;
	}

	async function submit(event: SubmitEvent) {
		event.preventDefault();
		if (submitting || !draftReady) return;
		error = '';
		prefilled = false;
		const entries: [string, Parameter][] = [];
		for (const row of parameters) {
			const name = row.name.trim();
			const raw = sampler === 'grid' ? row.values.split(',') : [row.min, row.max];
			const numbers = raw.map(Number);
			if (
				!name ||
				entries.some(([key]) => key === name) ||
				raw.some((value) => !value.trim()) ||
				numbers.some((value) => !Number.isFinite(value))
			) {
				error = m.opt_invalid_param();
				return;
			}
			entries.push([
				name,
				sampler === 'grid' ? { values: numbers } : { min: numbers[0], max: numbers[1] }
			]);
		}
		const request: Request = {
			strategy,
			sampler,
			picker,
			rounds,
			concurrency,
			review_period: rolling ? review.trim() : '',
			run_period: rolling ? run.trim() : '',
			parameters: Object.fromEntries(entries)
		};
		if (configText.trim()) {
			request.configs = { '@config.yml': configText };
			request.paths = ['@config.yml'];
		}
		if (draftRequest !== null) request.source_task_id = draftSource?.task_id;
		submitting = true;
		const response = await submitRun(request);
		submitting = false;
		if (response.code === 200 && response.data) {
			await selectTask(response.data.task_id);
			await refresh();
		} else error = response.msg ?? '';
	}

	async function cancel(id: number) {
		cancelling = true;
		const response = await cancelRun(id);
		cancelling = false;
		if (response.code === 200) await loadTask(id);
		else taskError = response.msg ?? '';
	}

	async function openTrial(trial: Trial) {
		if (!activeID) return;
		const id = activeID;
		selected = trial;
		detail = undefined;
		detailError = '';
		await tick();
		detailElement?.focus();
		detailElement?.scrollIntoView({ block: 'nearest' });
		if (trial.status === 'failed') return;
		const response = await getTrialDetail(id, trial.id);
		if (activeID !== id || selected?.id !== trial.id) return;
		if (response.code === 200) detail = response.data;
		else detailError = response.msg ?? '';
	}

	// The assistant sees which trial is open and can scroll the user to one.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({
			selection: selected ? pageSelection('opt_trial', selected.id) : undefined,
			draft: pageDraft(
				'optimize',
				optimizeSummary({
					strategy,
					sampler,
					picker,
					rounds,
					concurrency,
					rolling,
					review,
					run,
					parameters,
					config: configText
				})
			)
		});
		return () => setAgentContext?.({});
	});
	// The assistant may fill this form with a draft. It never submits: the person checks it first.
	let prefilled = $state(false);
	let restorePrefill = $state<() => void>();
	$effect(() =>
		registerFormPrefill('optimize', (fields) => {
			const mapped = mapOptimizePrefill(fields, { strategies, samplers, pickers });
			if (!mapped.ok) return { applied: false, reason: mapped.reason, detail: mapped.detail };
			const before = {
				strategy,
				sampler,
				picker,
				rounds,
				concurrency,
				rolling,
				review,
				run,
				configText,
				parameters: parameters.map((row) => ({ ...row }))
			};
			const next = mapped.values;
			if (next.strategy !== undefined) strategy = next.strategy;
			if (next.sampler !== undefined) sampler = next.sampler;
			if (next.picker !== undefined) picker = next.picker;
			if (next.rounds !== undefined) rounds = next.rounds;
			if (next.concurrency !== undefined) concurrency = next.concurrency;
			if (next.rolling !== undefined) rolling = next.rolling;
			if (next.review !== undefined) review = next.review;
			if (next.run !== undefined) run = next.run;
			if (next.config !== undefined) configText = next.config;
			if (next.parameters)
				parameters = next.parameters.map((row) => ({ id: nextParameter++, ...row }));
			const restore = () => {
				({ strategy, sampler, picker, rounds, concurrency, rolling, review, run, configText } =
					before);
				parameters = before.parameters;
				prefilled = false;
			};
			prefilled = true;
			restorePrefill = restore;
			return { applied: true, detail: `filled ${mapped.fields.join(', ')}`, undo: restore };
		})
	);
	$effect(() =>
		registerFocusTarget('opt_trial', (id) => {
			const trial = result?.trials.find((item) => item.id === id);
			if (!trial) return false;
			void openTrial(trial);
			return true;
		})
	);

	function openRow(event: MouseEvent, trial: Trial) {
		if ((event.target as HTMLElement).closest('a, button')) return;
		if (trial.status === 'failed') void openTrial(trial);
		else void goto(trialHref(trial));
	}

	function sortBy(key: 'score' | Metric) {
		sort = key;
		page = 0;
	}

	const trialHref = (trial: Trial) =>
		localizeHref(`/backtest/item?${trialSearch(activeID ?? '', trial.id)}`);

	function heatStyle(trial: Trial) {
		const value = trial.metrics?.[metric];
		if (value == null || trial.status !== 'ok') return '';
		const { min, max } = heatRange;
		let color = 'var(--bb-heat-down)';
		let fraction = 0.5;
		if (metric === 'drawdown') {
			fraction = min === max ? 0.5 : (value - min) / (max - min);
		} else {
			const peak = Math.max(Math.abs(min), Math.abs(max)) || 1;
			fraction = Math.abs(value) / peak;
			if (value >= 0) color = 'var(--bb-heat-up)';
		}
		return `background: color-mix(in oklch, ${color} ${Math.round(10 + 40 * fraction)}%, var(--color-base-100))`;
	}
	const heatLegend = $derived(
		metric === 'drawdown'
			? 'linear-gradient(to right, var(--color-base-100), var(--bb-heat-down))'
			: 'linear-gradient(to right, var(--bb-heat-down), var(--color-base-100), var(--bb-heat-up))'
	);
</script>

<svelte:head><title>{m.opt_workbench()} | BanBot</title></svelte:head>

{#snippet metricSummary(summary: Metrics, score?: number)}
	<dl class="flex flex-wrap gap-x-6 gap-y-2 tabular-nums">
		{#if score !== undefined}
			<div>
				<dt class="bb-subtle text-xs">{m.opt_score()}</dt>
				<dd class="font-semibold">{number(score, 3)}</dd>
			</div>
		{/if}
		{#each metrics as key (key)}
			<div>
				<dt class="bb-subtle text-xs">{metricLabels[key]()}</dt>
				<dd
					class="font-semibold"
					class:up={key === 'return' && (summary[key] ?? 0) > 0}
					class:down={key === 'return' && (summary[key] ?? 0) < 0}
				>
					{number(summary[key], key === 'steady' ? 3 : 2)}
				</dd>
			</div>
		{/each}
	</dl>
{/snippet}

{#snippet sortHead(key: 'score' | Metric, label: string)}
	<th
		class="num"
		aria-sort={sort === key ? (key === 'drawdown' ? 'ascending' : 'descending') : undefined}
	>
		<button
			type="button"
			class="inline-flex items-center gap-0.5 hover:text-base-content"
			class:text-base-content={sort === key}
			title={m.opt_sort()}
			onclick={() => sortBy(key)}
		>
			{label}<Icon name="chevron-down" class="size-3 {sort === key ? '' : 'opacity-0'}" />
		</button>
	</th>
{/snippet}

<div class="bb-page">
	<PageHeader title={m.opt_workbench()}>
		{#snippet actions()}
			<a
				class="btn btn-sm"
				href={localizeHref(
					activeID ? `${resolve('/(dev)/tasks')}?id=${activeID}` : resolve('/(dev)/tasks')
				)}>{m.task_center()}</a
			>
		{/snippet}
	</PageHeader>

	<div class="grid min-w-0 items-start gap-4 lg:grid-cols-[minmax(18rem,22rem)_minmax(0,1fr)]">
		<Panel
			title={m.opt_new()}
			class="lg:sticky lg:top-[calc(var(--bb-topbar-h)+1rem)] lg:max-h-[calc(100dvh-var(--bb-topbar-h)-2rem)] lg:overflow-auto"
		>
			<form class="flex flex-col gap-3" onsubmit={submit}>
				<PrefillNote
					show={prefilled}
					onundo={restorePrefill}
					ondismiss={() => (prefilled = false)}
				/>
				<label class="flex flex-col gap-1 text-sm">
					<span class="bb-muted">{m.strategy()}</span>
					<select class="select select-sm w-full" bind:value={strategy}>
						<option value="">{m.opt_all_policies()}</option>
						{#each strategies as name (name)}<option value={name}>{name}</option>{/each}
					</select>
				</label>
				<div class="grid grid-cols-2 gap-x-4 gap-y-3">
					<label class="flex flex-col gap-1 text-sm"
						><span class="bb-muted"
							>{m.opt_sampler()}<Tip text={m.opt_sampler_tip()} class="ml-1" /></span
						>
						<select class="select select-sm w-full" bind:value={sampler}>
							{#each samplers as name (name)}<option value={name}>{name}</option>{/each}
						</select>
					</label>
					<label class="flex flex-col gap-1 text-sm"
						><span class="bb-muted"
							>{m.opt_objective()}<Tip text={m.opt_objective_tip()} class="ml-1" /></span
						>
						<select class="select select-sm w-full" bind:value={picker}>
							{#each pickers as name (name)}<option value={name}>{name}</option>{/each}
						</select>
					</label>
					<label class="flex flex-col gap-1 text-sm"
						><span class="bb-muted" title={m.opt_max_500()}
							>{m.opt_rounds()} <span class="bb-subtle text-xs">({m.opt_max_500()})</span></span
						>
						<input
							class="input input-sm w-full"
							type="number"
							min="1"
							max="500"
							bind:value={rounds}
							disabled={sampler === 'grid'}
							required
						/>
					</label>
					<label class="flex flex-col gap-1 text-sm"
						><span class="bb-muted" title={m.opt_max_4()}
							>{m.opt_concurrency()} <span class="bb-subtle text-xs">({m.opt_max_4()})</span></span
						>
						<input
							class="input input-sm w-full"
							type="number"
							min="1"
							max="4"
							bind:value={concurrency}
							required
						/>
					</label>
				</div>
				<label class="flex items-center gap-2 text-sm"
					><input
						class="toggle toggle-sm"
						type="checkbox"
						bind:checked={rolling}
					/>{m.opt_rolling()}</label
				>
				{#if rolling}
					<div class="grid grid-cols-2 gap-x-4 gap-y-3">
						<label class="flex flex-col gap-1 text-sm"
							><span class="bb-muted">{m.opt_review_period()}</span><input
								class="input input-sm w-full"
								placeholder={m.opt_period_placeholder()}
								title={m.opt_period_placeholder()}
								bind:value={review}
								required
							/></label
						>
						<label class="flex flex-col gap-1 text-sm"
							><span class="bb-muted">{m.opt_run_period()}</span><input
								class="input input-sm w-full"
								placeholder={m.opt_period_placeholder()}
								title={m.opt_period_placeholder()}
								bind:value={run}
								required
							/></label
						>
					</div>
				{/if}
				<div
					role="group"
					aria-label={m.dr_opt_search_space()}
					class="flex flex-col gap-2 border-t border-base-300 pt-3"
				>
					<h3 class="text-sm font-semibold">
						{m.dr_opt_search_space()}<span class="bb-subtle ml-2 font-normal tabular-nums"
							>{parameters.length}</span
						>
					</h3>
					{#each parameters as parameter (parameter.id)}
						<div
							class="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] items-end gap-2 border-b border-base-300 pb-2"
						>
							<label class="col-span-2 flex flex-col gap-1 text-xs"
								><span class="bb-muted">{m.opt_parameter()}</span>
								<input class="input input-sm w-full" bind:value={parameter.name} required />
							</label>
							<button
								class="btn btn-square btn-sm btn-ghost"
								type="button"
								aria-label={m.opt_remove()}
								title={m.opt_remove()}
								onclick={() => (parameters = parameters.filter((row) => row.id !== parameter.id))}
								><Icon name="trash" class="size-4" /></button
							>
							{#if sampler === 'grid'}
								<label class="col-span-3 flex flex-col gap-1 text-xs"
									><span class="bb-muted">{m.opt_grid_values()}</span>
									<input class="input input-sm w-full" bind:value={parameter.values} required />
								</label>
							{:else}
								<label class="flex flex-col gap-1 text-xs"
									><span class="bb-muted">{m.opt_min()}</span><input
										class="input input-sm w-full"
										inputmode="decimal"
										bind:value={parameter.min}
										required
									/></label
								>
								<label class="flex flex-col gap-1 text-xs"
									><span class="bb-muted">{m.opt_max()}</span><input
										class="input input-sm w-full"
										inputmode="decimal"
										bind:value={parameter.max}
										required
									/></label
								>
							{/if}
						</div>
					{/each}
					<button
						type="button"
						class="btn btn-sm btn-ghost self-start"
						onclick={() =>
							parameters.push({ id: nextParameter++, name: '', min: '', max: '', values: '' })}
					>
						<Icon name="plus" class="size-4" />{m.opt_add_parameter()}
					</button>
				</div>
				{#if draftLoading}
					<p role="status" class="bb-muted flex items-center gap-2 text-sm">
						<span class="loading loading-spinner loading-xs"></span>{m.loading()}
					</p>
				{/if}
				{#if draftError}<p role="alert" class="break-words text-xs text-error">{draftError}</p>{/if}
				{#if draftSource}
					<section
						class="space-y-2 border-t border-base-300 pt-3 text-sm"
						aria-label={m.research_optimize_draft()}
					>
						<a
							class="link link-primary"
							href={localizeHref(`${resolve('/(dev)/tasks')}?id=${draftSource.task_id}`)}
							>{m.research_source_task({ id: String(draftSource.task_id) })}</a
						>
						<dl class="grid grid-cols-1 gap-2 text-[0.8125rem]">
							<div>
								<dt class="bb-subtle text-xs">{m.time_range()}</dt>
								<dd class="tabular-nums">
									{date(draftSource.start_ms)} – {date(draftSource.end_ms)}
								</dd>
							</div>
						</dl>
						<details class="text-[0.8125rem]">
							<summary class="bb-muted cursor-pointer text-xs">{m.opt_provenance_fp()}</summary>
							<dl class="mt-2 grid grid-cols-1 gap-2">
								<div>
									<dt class="bb-subtle text-xs">{m.bt_strategy_version()}</dt>
									<dd class="break-all">{researchEvidence(draftSource.strategy_version) || '-'}</dd>
								</div>
								<div>
									<dt class="bb-subtle text-xs">{m.bt_data_source()}</dt>
									<dd class="break-all">{researchEvidence(draftSource.data_source) || '-'}</dd>
								</div>
								{#if draftSource.config_fingerprint}
									<div>
										<dt class="bb-subtle text-xs">{m.research_config_hash()}</dt>
										<dd class="flex items-center gap-1">
											<Trunc
												text={draftSource.config_fingerprint}
												mono
												copy
												max="14rem"
												class="text-xs"
											/>
										</dd>
									</div>
								{/if}
								{#if draftSource.input_fingerprint}
									<div>
										<dt class="bb-subtle text-xs">{m.research_input_hash()}</dt>
										<dd class="flex items-center gap-1">
											<Trunc
												text={draftSource.input_fingerprint}
												mono
												copy
												max="14rem"
												class="text-xs"
											/>
										</dd>
									</div>
								{/if}
							</dl>
						</details>
					</section>
				{/if}
				<details class="border-t border-base-300 pt-3" open={draftRequest !== null}>
					<summary class="cursor-pointer text-sm font-semibold">{m.opt_config()}</summary>
					<textarea
						aria-label={m.opt_config()}
						class="textarea mt-2 w-full font-mono text-xs"
						rows="9"
						bind:value={configText}
						disabled={draftLoading}
					></textarea>
				</details>
				{#if error}<p role="alert" class="break-words text-xs text-error">{error}</p>{/if}
				<div
					class="sticky bottom-0 -mx-4 flex justify-end border-t border-base-300 bg-base-100 px-4 py-3"
				>
					<button
						class="btn btn-sm btn-primary"
						type="submit"
						disabled={submitting || !samplers.length || !draftReady}
					>
						{#if submitting}<span class="loading loading-spinner loading-xs"></span>{:else}<Icon
								name="play"
								class="size-4"
							/>{/if}{m.opt_submit()}
					</button>
				</div>
			</form>
		</Panel>

		<div class="flex min-w-0 flex-col gap-4">
			<Panel title={m.opt_tasks()} count={tasks.length || undefined}>
				{#snippet actions()}
					{#if tasks.length}
						<select
							aria-label={m.opt_tasks()}
							class="select select-sm w-full max-w-xs sm:w-72"
							value={activeID}
							onchange={(event) => void selectTask(Number(event.currentTarget.value))}
						>
							{#each tasks as task (task.id)}
								<option value={task.id}
									>#{task.id} · {task.strategy} · {taskStatus(task.status)}</option
								>
							{/each}
						</select>
					{/if}
				{/snippet}
				{#if taskError}<p role="alert" class="break-words text-sm text-error" class:mb-3={!!result}>
						{taskError}
					</p>{/if}
				{#if result}
					<div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-sm">
						<span
							aria-live="polite"
							class="badge badge-sm badge-soft {taskTone(result.task.status)}"
						>
							{#if result.task.status === 2}<span class="loading loading-spinner loading-xs"
								></span>{/if}{taskStatus(result.task.status)}
						</span>
						<a
							class="link link-primary"
							href={localizeHref(`${resolve('/(dev)/tasks')}?id=${result.task.id}`)}
							>{m.task_id()} #{result.task.id}</a
						>
						{#if result.task.strategy}<span class="min-w-0 break-all font-medium"
								>{result.task.strategy}</span
							>{/if}
						<time
							class="bb-muted tabular-nums"
							datetime={new Date(result.task.created_ms).toISOString()}
							>{date(result.task.created_ms)}</time
						>
						{#if result.task.status <= 2}
							<span class="ml-auto flex items-center gap-3">
								<progress
									aria-label={m.opt_running()}
									class="progress progress-primary h-1.5 w-28"
									value={result.task.progress}
									max="1"
								></progress>
								<span class="num w-9">{Math.floor(result.task.progress * 100)}%</span>
								<button
									class="btn btn-sm"
									disabled={cancelling}
									onclick={() => result && void cancel(result.task.id)}>{m.opt_cancel()}</button
								>
							</span>
						{/if}
					</div>
					{#if result.task.error}<p
							role="alert"
							class="mt-3 break-words border-t border-base-300 pt-3 text-sm text-error"
						>
							{result.task.error}
						</p>{/if}
				{:else if tasks.length || loading}
					{#if !taskError}
						<div class="flex items-center gap-4" role="status" aria-label={m.opt_loading()}>
							<div class="skeleton h-5 w-16"></div>
							<div class="skeleton h-4 w-24"></div>
							<div class="skeleton h-4 w-40"></div>
						</div>
					{/if}
				{:else if !taskError}
					<EmptyState icon="sliders" title={m.opt_empty()} description={m.dr_opt_empty_desc()} />
				{/if}
			</Panel>

			{#if result}
				{#if best}
					<Panel title={m.dr_opt_best_trial()}>
						{#snippet actions()}
							<a class="btn btn-sm btn-ghost" href={trialHref(best)}>{m.research_trial_report()}</a>
							{#if activeID}
								<a
									class="btn btn-sm"
									href={localizeHref(`/backtest/new?${trialSearch(activeID, best.id)}`)}
								>
									{m.dr_opt_backtest_best()}<Icon name="arrow-right" class="size-4" />
								</a>
							{/if}
						{/snippet}
						<div class="flex flex-wrap items-start gap-x-8 gap-y-3 text-sm">
							<div class="min-w-0 flex-1 basis-64">
								<div class="bb-subtle text-xs">
									<span class="font-mono">{best.id}</span> · {best.group}{#if windows.length > 1}
										· {date(best.start_ms)}{/if}
								</div>
								<p class="mt-0.5 break-words font-medium tabular-nums">
									{params(best.params) || '-'}
								</p>
							</div>
							{#if best.metrics}{@render metricSummary(best.metrics, best.score)}{/if}
							<div class="tabular-nums">
								<div class="bb-subtle text-xs">{m.dr_opt_trials_ok()}</div>
								<div class="font-semibold">{okCount} / {result.trials.length}</div>
							</div>
						</div>
					</Panel>
				{/if}

				{#if result.trials.length}
					<Panel title={m.opt_heatmap()}>
						{#snippet actions()}
							{#if xAxis && yAxis}
								<span class="bb-muted text-xs"
									>{heatGroup}{#if windows.length > 1}
										· {date(Number(heatWindow))}{/if}</span
								>
							{/if}
						{/snippet}
						{#if xAxis && yAxis}
							<div class="mb-3 flex flex-wrap gap-x-3 gap-y-2">
								<label class="flex flex-col gap-1 text-xs"
									><span class="bb-muted">{m.opt_x()}</span>
									<select
										class="select select-sm w-auto"
										value={xAxis}
										onchange={(event) => {
											xChoice = event.currentTarget.value;
											resetFilters();
										}}
									>
										{#each dimensions as name (name)}<option value={name}>{name}</option>{/each}
									</select>
								</label>
								<label class="flex flex-col gap-1 text-xs"
									><span class="bb-muted">{m.opt_y()}</span>
									<select
										class="select select-sm w-auto"
										value={yAxis}
										onchange={(event) => {
											yChoice = event.currentTarget.value;
											resetFilters();
										}}
									>
										{#each dimensions.filter((name) => name !== xAxis) as name (name)}<option
												value={name}>{name}</option
											>{/each}
									</select>
								</label>
								<label class="flex flex-col gap-1 text-xs"
									><span class="bb-muted">{m.opt_metric()}</span>
									<select class="select select-sm w-auto" bind:value={metric}>
										{#each metrics.slice(0, 3) as key (key)}<option value={key}
												>{metricLabels[key]()}</option
											>{/each}
									</select>
								</label>
								{#each remaining as name (name)}
									<label class="flex flex-col gap-1 text-xs"
										><span class="bb-muted">{name}</span>
										<select
											class="select select-sm w-auto"
											value={fixed[name] ?? String(values[name][0])}
											onchange={(event) => (fixed[name] = event.currentTarget.value)}
										>
											{#each values[name] as value (value)}<option value={String(value)}
													>{number(value, 8)}</option
												>{/each}
										</select>
									</label>
								{/each}
							</div>
							{#if Number.isFinite(heatRange.min)}
								<div class="bb-muted mb-2 flex items-center gap-2 text-xs tabular-nums">
									<span>{number(heatRange.min)}</span>
									<span
										class="h-2 w-40 rounded"
										style="background: {heatLegend}; border: 1px solid var(--color-base-300)"
										aria-hidden="true"
									></span>
									<span>{number(heatRange.max)}</span>
								</div>
							{/if}
							<ul class="bb-muted mb-2 flex flex-wrap gap-x-4 gap-y-1 text-xs">
								<li class="flex items-center gap-1">
									<span class="bb-subtle">-</span>{m.opt_missing()}
								</li>
								<li class="flex items-center gap-1">
									<Icon name="alert" class="size-3.5 text-error" />{m.opt_failed()}
								</li>
								<li class="flex items-center gap-1">
									<Icon name="info" class="size-3.5 text-warning" />{m.opt_insufficient()}
								</li>
							</ul>
							<div class="bb-scroll-x overflow-x-auto">
								<table class="table table-xs w-auto text-center">
									<thead
										><tr
											><th>{yAxis} / {xAxis}</th>
											{#each values[xAxis].slice(xPage * heatPageSize, (xPage + 1) * heatPageSize) as x (x)}<th
													scope="col">{number(x, 8)}</th
												>{/each}
										</tr></thead
									>
									<tbody>
										{#each values[yAxis].slice(yPage * heatPageSize, (yPage + 1) * heatPageSize) as y (y)}
											<tr
												><th scope="row">{number(y, 8)}</th>
												{#each values[xAxis].slice(xPage * heatPageSize, (xPage + 1) * heatPageSize) as x (x)}
													{@const cell = cells.get(`${x} / ${y}`)}
													<td class="heat-cell">
														{#if cell && cell.status !== 'failed'}
															<a
																class="heat-link"
																class:font-semibold={bestIDs.has(cell.id)}
																style={heatStyle(cell)}
																href={trialHref(cell)}
																aria-label={`${xAxis} ${x}, ${yAxis} ${y}, ${trialStatus(cell.status)}, ${number(cell.metrics?.[metric])}`}
															>
																{#if cell.status === 'insufficient'}<Icon
																		name="info"
																		class="mx-auto size-3.5 text-warning"
																	/>{:else}{number(cell.metrics?.[metric])}{/if}
															</a>
														{:else if cell}
															<button
																class="heat-link"
																style={heatStyle(cell)}
																title={trialStatus(cell.status)}
																aria-label={`${xAxis} ${x}, ${yAxis} ${y}, ${trialStatus(cell.status)}, ${number(cell.metrics?.[metric])}`}
																onclick={() => void openTrial(cell)}
															>
																{#if cell.status === 'failed'}<Icon
																		name="alert"
																		class="mx-auto size-3.5 text-error"
																	/>
																{:else if cell.status === 'insufficient'}<Icon
																		name="info"
																		class="mx-auto size-3.5 text-warning"
																	/>
																{:else}{number(cell.metrics?.[metric])}{/if}
															</button>
														{:else}<span class="bb-subtle" title={m.opt_missing()}>-</span>{/if}
													</td>
												{/each}
											</tr>
										{/each}
									</tbody>
								</table>
							</div>
							<div class="mt-2 flex flex-wrap gap-4 empty:hidden">
								{#if values[xAxis].length > heatPageSize}
									<div class="flex items-center gap-2 text-xs">
										{xAxis}
										<button class="btn btn-xs" disabled={!xPage} onclick={() => xPage--}
											>{m.opt_previous()}</button
										>
										<button
											class="btn btn-xs"
											disabled={(xPage + 1) * heatPageSize >= values[xAxis].length}
											onclick={() => xPage++}>{m.opt_next()}</button
										>
									</div>
								{/if}
								{#if values[yAxis].length > heatPageSize}
									<div class="flex items-center gap-2 text-xs">
										{yAxis}
										<button class="btn btn-xs" disabled={!yPage} onclick={() => yPage--}
											>{m.opt_previous()}</button
										>
										<button
											class="btn btn-xs"
											disabled={(yPage + 1) * heatPageSize >= values[yAxis].length}
											onclick={() => yPage++}>{m.opt_next()}</button
										>
									</div>
								{/if}
							</div>
						{:else}<p class="bb-muted text-sm">{m.opt_heat_axes()}</p>{/if}
					</Panel>
				{/if}

				{#if result.windows.length}
					<Panel title={m.opt_windows()} count={result.windows.length} flush>
						<table class="table table-sm table-pin-rows">
							<thead>
								<tr>
									<th>{m.opt_training()}</th><th>{m.opt_testing()}</th><th>{m.opt_selected()}</th>
									<th class="num">{m.opt_test_orders()}</th>
									{#each metrics as key (key)}<th class="num">{metricLabels[key]()}</th>{/each}
								</tr>
							</thead>
							<tbody>
								{#each result.windows as window (window.train_end_ms)}
									<tr>
										<td class="whitespace-nowrap">
											<button
												class="link link-primary text-left"
												onclick={() => {
													windowStart = String(window.train_start_ms);
													resetFilters();
												}}
											>
												{date(window.train_start_ms)} → {date(window.train_end_ms)}
											</button>
										</td>
										<td class="whitespace-nowrap"
											>{date(window.train_end_ms)} → {date(window.test_end_ms)}</td
										>
										<td class="max-w-80">
											{#each Object.entries(window.policies ?? {}) as [name, entries] (name)}
												<div class="truncate" title="{name} {params(entries)}">
													<span class="font-medium">{name}</span>
													<span class="font-mono text-xs">{params(entries)}</span>
												</div>
											{:else}<span class="bb-muted">{m.opt_skipped()}</span>{/each}
										</td>
										<td class="num">{window.cumulative ? window.test_orders : '-'}</td>
										{#each metrics as key (key)}
											{@const v = window.cumulative?.[key]}
											<td
												class="num"
												class:up={key === 'return' && (v ?? 0) > 0}
												class:down={key === 'return' && (v ?? 0) < 0}>{number(v)}</td
											>
										{/each}
									</tr>
								{/each}
							</tbody>
						</table>
					</Panel>
				{/if}

				<Panel title={m.opt_trials()} count={result.trials.length} flush>
					{#snippet actions()}
						{#if result?.trials.length}
							<select
								class="select select-sm w-44"
								aria-label={m.opt_group()}
								bind:value={group}
								onchange={resetFilters}
							>
								<option value="">{m.opt_group()}: {m.opt_all()}</option
								>{#each groups as name (name)}<option value={name}>{name}</option>{/each}
							</select>
							{#if windows.length > 1}
								<select
									class="select select-sm w-52"
									aria-label={m.opt_window()}
									bind:value={windowStart}
									onchange={resetFilters}
								>
									<option value="">{m.opt_window()}: {m.opt_all()}</option
									>{#each windows as ms (ms)}<option value={String(ms)}>{date(ms)}</option>{/each}
								</select>
							{/if}
							<select
								class="select select-sm w-36"
								aria-label={m.opt_status()}
								bind:value={status}
								onchange={() => (page = 0)}
							>
								<option value="">{m.opt_status()}: {m.opt_all()}</option>
								{#each ['ok', 'failed', 'insufficient'] as state (state)}<option value={state}
										>{trialStatus(state as Trial['status'])}</option
									>{/each}
							</select>
						{/if}
					{/snippet}
					{#if result.trials.length}
						<table class="table table-sm table-pin-rows">
							<thead
								><tr
									><th>{m.opt_trial_id()}</th><th>{m.opt_parameters()}</th><th>{m.opt_status()}</th>
									{@render sortHead('score', m.opt_score())}
									{#each metrics as key (key)}{@render sortHead(key, metricLabels[key]())}{/each}
								</tr></thead
							>
							<tbody>
								{#each filtered.slice(page * pageSize, (page + 1) * pageSize) as trial (trial.id)}
									{@const top = bestIDs.has(trial.id)}
									<tr
										class="cursor-pointer"
										class:font-semibold={top}
										onclick={(event) => openRow(event, trial)}
									>
										<td class="max-w-40 whitespace-nowrap">
											{#if trial.status === 'failed'}
												<button
													class="link link-primary font-mono"
													title={trial.group}
													onclick={() => void openTrial(trial)}>{trial.id}</button
												>
											{:else}
												<a
													class="link link-primary font-mono"
													title={trial.group}
													href={trialHref(trial)}>{trial.id}</a
												>
											{/if}
											{#if top}<span
													class="badge badge-sm badge-soft badge-primary ml-1.5 font-medium"
													>{m.dr_opt_best()}</span
												>{/if}
										</td>
										<td class="max-w-80 min-w-40">
											<span class="block truncate font-mono text-xs" title={params(trial.params)}
												>{params(trial.params)}</span
											>
										</td>
										<td
											class="whitespace-nowrap"
											class:text-error={trial.status === 'failed'}
											class:bb-muted={trial.status === 'insufficient'}
											>{trialStatus(trial.status)}</td
										>
										<td class="num">{number(trial.score, 3)}</td>
										{#each metrics as key (key)}
											<td
												class="num"
												class:up={key === 'return' && (trial.metrics?.return ?? 0) > 0}
												class:down={key === 'return' && (trial.metrics?.return ?? 0) < 0}
												>{number(trial.metrics?.[key], key === 'steady' ? 3 : 2)}</td
											>
										{/each}
									</tr>
								{:else}<tr
										><td colspan={metrics.length + 4} class="bb-muted py-6 text-center"
											>{m.dr_opt_filter_empty()}</td
										></tr
									>{/each}
							</tbody>
						</table>
						{#if filtered.length > 0}
							<div
								class="flex items-center justify-end gap-3 border-t border-base-300 px-3 py-2 text-[0.8125rem]"
							>
								<span class="bb-muted mr-auto tabular-nums"
									>{m.opt_trials_range({
										from: page * pageSize + 1,
										to: Math.min((page + 1) * pageSize, filtered.length),
										total: filtered.length
									})}</span
								>
								{#if filtered.length > pageSize}
									<span class="tabular-nums"
										>{page + 1} / {Math.ceil(filtered.length / pageSize)}</span
									>
									<button class="btn btn-sm btn-ghost" disabled={page === 0} onclick={() => page--}
										>{m.opt_previous()}</button
									>
									<button
										class="btn btn-sm btn-ghost"
										disabled={(page + 1) * pageSize >= filtered.length}
										onclick={() => page++}>{m.opt_next()}</button
									>
								{/if}
							</div>
						{/if}
					{:else if result.task.status <= 2}
						<p class="bb-muted flex items-center gap-2 p-4 text-sm" role="status">
							<span class="loading loading-spinner loading-xs"></span>{taskStatus(
								result.task.status
							)}
						</p>
					{:else}
						<EmptyState icon="sliders" title={m.opt_no_trials()} />
					{/if}
				</Panel>

				{#if selected}
					<section
						class="bb-panel"
						aria-label={m.opt_trial_detail()}
						tabindex="-1"
						bind:this={detailElement}
					>
						<div class="bb-panel-head">
							<h2 class="bb-panel-title">
								{m.opt_trial_detail()}
								<span class="ml-1 font-mono text-xs font-normal">{selected.id}</span>
							</h2>
							<span
								class="badge badge-sm badge-soft"
								class:badge-error={selected.status === 'failed'}
								>{trialStatus(selected.status)}</span
							>
							{#if activeID}
								<a
									class="btn btn-sm"
									href={localizeHref(`/backtest/new?${trialSearch(activeID, selected.id)}`)}
									>{m.research_trial_new()}</a
								>
							{/if}
							<button class="btn btn-sm btn-ghost" onclick={() => (selected = undefined)}
								><Icon name="x" class="size-4" />{m.opt_close()}</button
							>
						</div>
						<div class="bb-panel-body space-y-3 text-sm">
							<p class="bb-muted">{selected.group}</p>
							<RunProvenance source={m.u5_provenance_trial_row()} {...selectedWindows} />
							<p class="break-words tabular-nums">{params(selected.params)}</p>
							{#if selected.metrics}{@render metricSummary(selected.metrics)}{/if}
							{#if selected.error}<p class="break-words text-error">{selected.error}</p>{/if}
							{#if detailError}<p role="alert" class="text-error">{detailError}</p>{/if}
							{#if detail}
								<details>
									<summary class="cursor-pointer"
										>{m.opt_details()} · {m.u5_provenance_trial_detail()}</summary
									>
									<CopyButton text={() => JSON.stringify(detail, null, 2)} size="xs" class="mt-1" />
									<pre
										class="mt-2 max-h-96 overflow-auto rounded bg-base-200 p-3 text-xs">{JSON.stringify(
											detail,
											null,
											2
										)}</pre>
								</details>
							{:else if !detailError && selected.status !== 'failed'}
								<p class="bb-muted flex items-center gap-2" role="status">
									<span class="loading loading-spinner loading-xs"></span>{m.opt_loading()}
								</p>
							{/if}
						</div>
					</section>
				{/if}
			{/if}
		</div>
	</div>
</div>

<style>
	td.heat-cell {
		padding: 0;
		border: 1px solid var(--color-base-300);
	}
	.heat-link {
		display: block;
		width: 100%;
		min-width: 3rem;
		min-height: 1.75rem;
		padding-inline: 0.5rem;
		line-height: 1.75rem;
		cursor: pointer;
	}
	.heat-link:hover {
		text-decoration: underline;
	}
	.heat-link:focus-visible {
		outline: 2px solid var(--color-primary);
		outline-offset: -2px;
	}
</style>
