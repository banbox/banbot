<script lang="ts">
	import { getContext, onMount } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageSelection } from '$lib/agent/context';
	import { registerFocusTarget } from '$lib/agent/uibus';
	import { browser } from '$app/env';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { getApi, postApi } from '$lib/netio';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { fmtDateStr, formatLogTimes } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { site } from '$lib/stores/site';
	import { modals } from '$lib/stores/modals';
	import { alerts } from '$lib/stores/alerts';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { paperDeployHref } from '$lib/backtest/research';
	import { PageHeader, Panel, EmptyState } from '$lib/ui';

	const modeLabels = {
		data_download: m.wp15_download_task,
		data_import: m.task_import,
		data_export: m.task_export,
		build: m.task_build,
		backtest: m.backtest,
		optimize: m.optimize
	};
	const interrupted = 6;
	const statusLabels = [
		m.task_unknown,
		m.opt_queued,
		m.opt_running,
		m.opt_done,
		m.opt_failed,
		m.opt_cancelled,
		m.task_interrupted
	];
	const statusColors = [
		'',
		'',
		'badge-info',
		'badge-success',
		'badge-error',
		'badge-warning',
		'badge-warning'
	];
	const stageLabels: Record<string, () => string> = {
		preparing: m.task_preparing,
		downloading: m.task_downloading,
		importing: m.task_importing,
		exporting: m.task_exporting,
		updating_ranges: m.task_updating_coverage,
		cancelling: m.task_cancelling,
		cancelled: m.opt_cancelled,
		completed: m.opt_done,
		failed: m.opt_failed,
		interrupted: m.task_interrupted
	};
	const maintenanceErrors: Record<string, () => string> = {
		archive_read: m.task_archive_read,
		archive_invalid: m.task_archive_invalid,
		export_invalid: m.task_export_invalid,
		archive_write: m.task_archive_write,
		storage: m.task_storage_failed,
		exchange: m.task_exchange_failed,
		selection: m.task_selection_failed,
		timeout: m.task_timed_out,
		unknown: m.task_maintenance_failed
	};
	type Task = {
		id: number;
		mode: keyof typeof modeLabels;
		status: number;
		progress: number;
		createAt: number;
		startAt?: number;
		stopAt?: number;
		strats?: string;
		periods?: string;
		pairs?: string;
		no_data?: boolean;
		run_progress?: {
			elapsed_ms?: number;
			phase?: 'preparing' | 'replaying';
			simulated_date?: string;
			progress_basis?: string;
		};
		canCancel?: boolean;
		error?: string;
		log?: string;
		logPartial?: boolean;
		build?: { os: string; arch: string; name: string; artifact: boolean };
		maintenance?: {
			stage: string;
			records?: number;
			updated_at: number;
			failure?: string;
			failure_code?: string;
			venue?: string;
			market?: string;
			archive?: string;
			events?: string[];
		};
	};

	const taskID = $derived(browser ? (page.url.searchParams.get('id') ?? '') : '');
	const taskHref = (id: number | string) => localizeHref(`/tasks?id=${id}`);
	const label = (task: Task) => (modeLabels[task.mode] ?? m.task_unknown)();
	const stamp = (time: number) => fmtDateStr(time, 'YYYY-MM-DD HH:mm:ss', $displayTimezone);
	const percent = (progress: number) => `${Math.round(Math.min(1, Math.max(0, progress)) * 100)}%`;
	const elapsed = (ms: number) => {
		const s = Math.floor(ms / 1000);
		return s < 60 ? `${s}s` : `${Math.floor(s / 60)}m ${s % 60}s`;
	};
	// failed, cancelled and interrupted tasks store progress 1: it is not completion
	const ended = (task: Task) => task.status >= 4;
	// The assistant sees which task is open and can point at one.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({ selection: pageSelection('bt_task', taskID) });
		return () => setAgentContext?.({});
	});
	for (const kind of ['task', 'bt_task']) {
		$effect(() =>
			registerFocusTarget(kind, async (id) => {
				if (!/^[1-9]\d{0,17}$/.test(id)) return false;
				await goto(taskHref(id));
				return true;
			})
		);
	}
	let mode = $state('');
	let status = $state(0);
	let tasks = $state<Task[]>([]);
	let selected = $state<Task>();
	let next = $state('');
	let paged = false;
	let listBusy = $state(true);
	let detailBusy = $state(true);
	let cancelling = $state(false);
	let rerunning = $state(false);
	let listError = $state('');
	let detailError = $state('');
	let notice = $state('');
	let listRequest = 0;
	let detailRequest = 0;

	async function loadList(
		filters: { mode: string; status: number },
		cursor = '',
		background = false
	) {
		const request = ++listRequest;
		if (!background) listBusy = true;
		const res = await getApi('/dev/tasks', { ...filters, cursor });
		if (request !== listRequest) return;
		listBusy = false;
		if (res.code === 200) {
			tasks = cursor ? [...tasks, ...res.items] : res.items;
			next = res.next_cursor ?? '';
			paged = !!cursor || (background && paged);
			listError = '';
		} else {
			listError = m.task_list_error();
		}
	}

	async function loadDetail(id: string, background = false) {
		const request = ++detailRequest;
		if (!id) return;
		if (!background) detailBusy = true;
		const res = await getApi('/dev/task', { id });
		if (request !== detailRequest) return;
		detailBusy = false;
		if (res.code === 200) {
			selected = res as unknown as Task;
			detailError = '';
		} else {
			detailError = res.code === 404 ? m.task_missing() : m.task_detail_error();
		}
	}

	$effect(() => {
		void loadList({ mode, status });
	});
	$effect(() => {
		selected = undefined;
		detailError = '';
		notice = '';
		void loadDetail(taskID);
	});

	onMount(() => {
		const interval = setInterval(() => {
			if (taskID && !detailBusy && (selected?.status === 1 || selected?.status === 2))
				void loadDetail(taskID, true);
			if (!listBusy && !paged) void loadList({ mode, status }, '', true);
		}, 4000);
		return () => {
			clearInterval(interval);
			listRequest++;
			detailRequest++;
		};
	});

	async function copyLink(id: number) {
		const url = new URL(taskHref(id), page.url.href).href;
		try {
			await navigator.clipboard.writeText(url);
			alerts.success(m.task_link_copied());
		} catch {
			notice = url;
		}
	}

	async function cancelTask(task: Task) {
		if (cancelling || !(await modals.confirm(m.task_confirm_cancel({ id: task.id })))) return;
		cancelling = true;
		notice = '';
		const res = await postApi('/dev/cancel_task', { task_id: task.id });
		cancelling = false;
		if (String(task.id) === taskID) {
			if (res.code !== 200) notice = res.msg || m.task_detail_error();
			await loadDetail(taskID, true);
		}
		await loadList({ mode, status }, '', true);
	}

	async function rerunBacktest(task: Task) {
		if (rerunning) return;
		rerunning = true;
		notice = '';
		try {
			const res = await postApi('/dev/rerun_backtest', { task_id: task.id });
			if (String(task.id) !== taskID) return;
			if (res.code === 200 && res.id) await goto(taskHref(res.id));
			else notice = m.task_rerun_error();
		} finally {
			rerunning = false;
		}
	}

	const filtered = $derived(!!mode || status !== 0);
	function clearFilters() {
		mode = '';
		status = 0;
	}

	function openRow(event: MouseEvent, id: number) {
		// 行内的链接和按钮自己处理点击
		if ((event.target as HTMLElement).closest('a, button')) return;
		void goto(taskHref(id));
	}

	function refresh() {
		void loadList({ mode, status });
		if (taskID) void loadDetail(taskID);
	}
</script>

<svelte:head><title>{m.task_center()} · BanBot</title></svelte:head>

{#snippet statusBadge(task: Task)}
	<span class="badge badge-sm badge-soft {statusColors[task.status] || ''}"
		>{(statusLabels[task.status] ?? m.task_unknown)()}</span
	>
{/snippet}

{#snippet runNote(task: Task)}
	{#if task.run_progress}
		{@const run = task.run_progress}
		<span class="block text-xs bb-muted" title={run.progress_basis && m.ux20_progress_basis()}>
			{#if run.elapsed_ms !== undefined}{m.ux20_elapsed({ time: elapsed(run.elapsed_ms) })}{/if}
			{#if run.phase === 'preparing'}· {m.ux20_preparing()}{:else if run.simulated_date}·
				{m.ux20_replaying({ date: run.simulated_date })}{/if}
		</span>
	{/if}
{/snippet}

{#snippet progressBar(task: Task)}
	{#if ended(task)}
		<span class="bb-subtle">{(statusLabels[task.status] ?? m.task_unknown)()}</span>
	{:else if task.status === 2 || task.progress > 0}
		<span class="flex items-center justify-end gap-2">
			<progress
				class="progress progress-primary h-1 w-16 max-sm:hidden"
				value={task.progress}
				max={1}
				aria-label={m.task_progress()}
			></progress>
			<span class="num w-9 text-xs">{percent(task.progress)}</span>
		</span>
		{@render runNote(task)}
	{:else}
		<span class="bb-subtle">-</span>
	{/if}
{/snippet}

<div class="bb-page">
	<p class="sr-only" role="status">
		{m.a11y_tasks_active({ count: tasks.filter((t) => t.status === 1 || t.status === 2).length })}
	</p>
	<PageHeader title={m.task_center()} description={m.dev_task_desc()}>
		{#snippet actions()}
			<button type="button" class="btn btn-sm" onclick={refresh}
				><Icon name="refresh" class="size-4" />{m.refresh()}</button
			>
		{/snippet}
		<div class="bb-toolbar">
			<select class="select select-sm w-auto" aria-label={m.task_type()} bind:value={mode}>
				<option value="">{m.task_all_types()}</option>
				{#each Object.entries(modeLabels) as [type, title] (type)}
					<option value={type}>{title()}</option>
				{/each}
			</select>
			<select class="select select-sm w-auto" aria-label={m.status()} bind:value={status}>
				<option value={0}>{m.any_status()}</option>
				{#each statusLabels.slice(1) as statusLabel, index (index)}
					<option value={index + 1}>{statusLabel()}</option>
				{/each}
			</select>
			{#if filtered}
				<button type="button" class="btn btn-ghost btn-sm" onclick={clearFilters}>
					<Icon name="x" class="size-4" />{m.dev_task_clear_filters()}
				</button>
			{/if}
		</div>
	</PageHeader>

	<div
		class="grid min-w-0 items-start gap-4"
		class:lg:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]={!!taskID}
	>
		<section class="min-w-0" class:max-lg:hidden={!!taskID} aria-label={m.task_center()}>
			<Panel flush>
				{#if listBusy && !tasks.length}
					<ul class="divide-y divide-base-300" role="status" aria-label={m.loading()}>
						{#each [...Array(6).keys()] as _i (_i)}
							<li class="flex items-center gap-4 px-3 py-2.5">
								<span class="skeleton h-4 w-28"></span>
								<span class="skeleton h-4 w-40 max-sm:hidden"></span>
								<span class="skeleton ml-auto h-4 w-14"></span>
							</li>
						{/each}
					</ul>
				{:else if listError}
					<EmptyState
						tone="error"
						icon="alert"
						title={listError}
						description={m.dev_task_load_failed_desc()}
					>
						<button type="button" class="btn btn-sm" onclick={refresh}
							><Icon name="refresh" class="size-4" />{m.refresh()}</button
						>
					</EmptyState>
				{:else if !tasks.length}
					{#if filtered}
						<EmptyState icon="filter" title={m.task_empty()}>
							<button type="button" class="btn btn-sm" onclick={clearFilters}
								>{m.dev_task_clear_filters()}</button
							>
						</EmptyState>
					{:else}
						<EmptyState
							icon="number-list"
							title={m.dev_task_empty_title()}
							description={m.dev_task_empty_desc()}
						>
							<a class="btn btn-sm" href={localizeHref('/data')}>{m.nav_market_data()}</a>
							<a class="btn btn-sm" href={localizeHref('/optimize')}>{m.optimize()}</a>
							<a class="btn btn-sm btn-primary" href={localizeHref('/backtest/new')}
								>{m.onboarding_new_backtest()}</a
							>
						</EmptyState>
					{/if}
				{:else}
					<table class="table table-sm table-pin-rows">
						<thead>
							<tr>
								<th>{m.dev_task_col_task()}</th>
								{#if !taskID}<th class="max-sm:hidden">{m.dev_task_col_target()}</th>{/if}
								<th>{m.status()}</th>
								<th class="num">{m.task_progress()}</th>
								{#if !taskID}
									<th class="max-md:hidden">{m.wp15_download_submitted()}</th>
									<th class="w-0 text-right max-sm:hidden">{m.actions()}</th>
								{/if}
							</tr>
						</thead>
						<tbody>
							{#each tasks as task (task.id)}
								{@const current = taskID === String(task.id)}
								<tr
									class="cursor-pointer"
									class:is-current={current}
									onclick={(event) => openRow(event, task.id)}
								>
									<td class="whitespace-nowrap">
										<a
											href={taskHref(task.id)}
											class="font-medium hover:text-primary"
											aria-current={current ? 'page' : undefined}
										>
											<span class="num text-xs font-normal bb-subtle">#{task.id}</span>
											{label(task)}
										</a>
										{#if task.strats || task.pairs}
											<p
												class="max-w-36 truncate text-xs bb-subtle sm:max-w-56"
												class:sm:hidden={!taskID}
												title={task.strats || task.pairs}
											>
												{task.strats || task.pairs}
											</p>
										{/if}
									</td>
									{#if !taskID}
										<td class="max-w-80 max-sm:hidden">
											{#if task.strats || task.pairs}
												<span class="block truncate" title={task.strats || task.pairs}
													>{task.strats || task.pairs}</span
												>
											{:else}
												<span class="bb-subtle">-</span>
											{/if}
										</td>
									{/if}
									<td>{@render statusBadge(task)}</td>
									<td class="num">{@render progressBar(task)}</td>
									{#if !taskID}
										<td class="whitespace-nowrap bb-muted max-md:hidden">{stamp(task.createAt)}</td>
										<td class="text-right max-sm:hidden">
											<span class="inline-flex items-center justify-end gap-1">
												{#if task.mode === 'optimize'}
													<a
														class="btn btn-ghost btn-xs"
														href={localizeHref(`/optimize?id=${task.id}`)}
														aria-label={m.task_trials()}>{m.opt_trials()}</a
													>
												{:else if task.mode === 'backtest' && task.status === 3}
													<a
														class="btn btn-ghost btn-xs"
														href={localizeHref(`/backtest/item?id=${task.id}`)}
														aria-label={m.task_report()}>{m.dev_task_report()}</a
													>
												{/if}
												{#if task.status === 4}
													<a class="btn btn-ghost btn-xs" href={taskHref(task.id)}
														>{m.ux19_view_error()}</a
													>
												{/if}
												{#if task.canCancel}
													<button
														type="button"
														class="btn btn-ghost btn-xs text-error"
														disabled={cancelling}
														onclick={() => cancelTask(task)}>{m.cancel()}</button
													>
												{/if}
											</span>
										</td>
									{/if}
								</tr>
							{/each}
						</tbody>
					</table>
					{#if next}
						<div class="border-t border-base-300 p-2 text-center">
							<button
								type="button"
								class="btn btn-ghost btn-sm"
								disabled={listBusy}
								onclick={() => loadList({ mode, status }, next)}
							>
								{#if listBusy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
									></span>{/if}{m.load_more()}
							</button>
						</div>
					{/if}
				{/if}
			</Panel>
		</section>

		{#if taskID}
			<section
				class="bb-panel min-w-0 lg:sticky lg:top-[calc(var(--bb-topbar-h)+1rem)] lg:max-h-[calc(100dvh-var(--bb-topbar-h)-2rem)] lg:overflow-auto"
				aria-label={m.task_details()}
			>
				{#if detailError}
					<EmptyState tone="error" icon="alert" title={detailError}>
						<a class="btn btn-sm" href={localizeHref('/tasks')}>{m.back()}</a>
						<button type="button" class="btn btn-sm" onclick={() => loadDetail(taskID)}
							><Icon name="refresh" class="size-4" />{m.refresh()}</button
						>
					</EmptyState>
				{:else if detailBusy && !selected}
					<div class="flex flex-col gap-3 p-4" role="status" aria-label={m.loading()}>
						<span class="skeleton h-5 w-48"></span>
						<span class="skeleton h-4 w-full"></span>
						<span class="skeleton h-4 w-2/3"></span>
						<span class="skeleton h-32 w-full"></span>
					</div>
				{:else if selected}
					{@const task = selected}
					<div class="bb-panel-head">
						<a
							href={localizeHref('/tasks')}
							class="btn btn-ghost btn-sm btn-square lg:hidden"
							aria-label={m.back()}
							title={m.back()}
						>
							<Icon name="arrow-left" class="size-4" />
						</a>
						<h2 class="bb-panel-title flex flex-wrap items-center gap-2">
							<span>{label(task)} <span class="num font-normal bb-subtle">#{task.id}</span></span>
							{@render statusBadge(task)}
						</h2>
						<div class="bb-toolbar">
							{#if task.status === interrupted}
								{#if task.mode === 'backtest'}
									<button
										type="button"
										class="btn btn-sm"
										disabled={rerunning}
										onclick={() => rerunBacktest(task)}
									>
										<Icon name="refresh" class="size-4" />{rerunning
											? m.loading()
											: m.task_rerun_backtest()}
									</button>
								{:else if task.mode === 'optimize'}
									<a class="btn btn-sm" href={localizeHref('/optimize')}
										>{m.task_restart_optimize()}</a
									>
								{:else if task.maintenance}
									<a class="btn btn-sm" href={localizeHref('/data')}>{m.task_open_data_tools()}</a>
								{/if}
							{/if}
							{#if task.canCancel}
								<button
									type="button"
									class="btn btn-outline btn-error btn-sm"
									disabled={cancelling}
									onclick={() => cancelTask(task)}
								>
									<Icon name="x" class="size-4" />{m.cancel()}
								</button>
							{/if}
							<button type="button" class="btn btn-ghost btn-sm" onclick={() => copyLink(task.id)}>
								<Icon name="doc-copy" class="size-4" />{m.task_copy_link()}
							</button>
							<a
								href={localizeHref('/tasks')}
								class="btn btn-ghost btn-sm btn-square max-lg:hidden"
								aria-label={m.dev_task_close_detail()}
								title={m.dev_task_close_detail()}
							>
								<Icon name="x" class="size-4" />
							</a>
						</div>
					</div>

					<div class="flex flex-col gap-3 p-4">
						{#if notice}<p role="status" class="text-[0.8125rem] bb-muted [overflow-wrap:anywhere]">
								{notice}
							</p>{/if}
						{#if !ended(task) && (task.status === 2 || task.progress > 0)}
							<div class="flex items-center gap-3">
								<progress
									class="progress progress-primary h-1 grow"
									value={task.progress}
									max={1}
									aria-label={m.task_progress()}
								></progress>
								<span class="num text-xs">{percent(task.progress)}</span>
							</div>
							{@render runNote(task)}
						{/if}
						{#if task.status === 4}
							<p class="alert alert-error alert-soft text-sm [overflow-wrap:anywhere]" role="alert">
								{task.error ||
									maintenanceErrors[task.maintenance?.failure_code ?? '']?.() ||
									task.maintenance?.failure ||
									m.task_failure_unavailable()}
							</p>
						{:else if task.status === interrupted}
							<p class="alert alert-warning alert-soft text-sm" role="status">
								{m.task_interrupted_detail()}
							</p>
						{/if}

						<div>
							<h3 class="mb-1.5 text-sm font-semibold">{m.task_inputs()}</h3>
							<dl class="bb-dl">
								<dt>{m.wp15_download_submitted()}</dt>
								<dd>{stamp(task.createAt)}</dd>
								{#if task.strats}<dt>{m.strategy()}</dt>
									<dd class="max-h-24 overflow-auto" title={task.strats}>{task.strats}</dd>{/if}
								{#if task.pairs}<dt>{m.symbols()}</dt>
									<dd class="max-h-24 overflow-auto" title={task.pairs}>{task.pairs}</dd>{/if}
								{#if task.periods}<dt>{m.timeframe()}</dt>
									<dd>{task.periods}</dd>{/if}
								{#if task.startAt && task.stopAt}<dt>{m.time_range()}</dt>
									<dd>{stamp(task.startAt)} ~ {stamp(task.stopAt)}</dd>{/if}
								{#if task.build}<dt>{m.task_platform()}</dt>
									<dd>{task.build.os}/{task.build.arch}</dd>{/if}
								{#if task.maintenance}
									{@const data = task.maintenance}
									{#if data.venue || data.market}
										<dt>{m.task_market()}</dt>
										<dd>{[data.market, data.venue].filter(Boolean).join(' / ')}</dd>
									{/if}
									{#if data.archive}<dt>{m.task_archive()}</dt>
										<dd>{data.archive}</dd>{/if}
									<dt>{m.task_stage()}</dt>
									<dd>{(stageLabels[data.stage] ?? m.task_unknown)()}</dd>
									<dt>{m.task_records()}</dt>
									<dd>{data.records ?? '-'}</dd>
									{#if data.updated_at}<dt>{m.task_updated()}</dt>
										<dd>{stamp(data.updated_at)}</dd>{/if}
								{/if}
							</dl>
						</div>

						<div class="border-t border-base-300 pt-3">
							<h3 class="mb-1.5 text-sm font-semibold">{m.task_artifacts()}</h3>
							{#if task.mode === 'optimize'}
								<a
									class="link link-primary text-[0.8125rem]"
									href={localizeHref(`/optimize?id=${task.id}`)}>{m.task_trials()}</a
								>
							{:else if task.mode === 'backtest' && task.status === 3}
								<div class="flex flex-wrap gap-x-4 gap-y-2 text-[0.8125rem]">
									<a class="link link-primary" href={localizeHref(`/backtest/item?id=${task.id}`)}
										>{m.task_report()}</a
									>
									{#if task.no_data}<span class="text-warning">{m.ux19_no_bars_title()}</span
										>{:else}<a
											class="link link-primary"
											href={localizeHref(paperDeployHref(task.id))}>{m.research_paper_preview()}</a
										>{/if}
								</div>
							{:else if task.build?.artifact}
								<div class="flex flex-wrap gap-x-4 gap-y-2 text-[0.8125rem]">
									<a
										class="link link-primary break-all"
										href={`${$site.apiHost.replace(/\/$/, '')}/api/dev/task_artifact?id=${task.id}`}
										download
									>
										{m.download()}
										{task.build.name}
									</a>
									<a class="link link-primary" href={localizeHref('/trade')}
										>{m.dev_open_deploy()}</a
									>
								</div>
							{:else if task.maintenance && (task.status === 3 || (task.maintenance.records ?? 0) > 0)}
								<a class="link link-primary text-[0.8125rem]" href={localizeHref('/data')}
									>{m.task_data_output()}</a
								>
							{:else}
								<p class="text-[0.8125rem] bb-muted">{m.task_no_artifacts()}</p>
							{/if}
						</div>

						<div class="border-t border-base-300 pt-3">
							<h3 class="mb-1.5 text-sm font-semibold">
								{task.logPartial ? m.task_log_tail() : m.logs()}
							</h3>
							{#if task.log}
								<pre
									class="max-h-96 overflow-auto rounded bg-base-200 p-3 text-xs leading-relaxed whitespace-pre-wrap [overflow-wrap:anywhere]"
									tabindex="0">{formatLogTimes(task.log, $displayTimezone)}</pre>
							{:else if task.maintenance?.events?.length}
								<ol class="list-decimal space-y-1 pl-6 text-[0.8125rem]">
									{#each task.maintenance.events as event, _i (_i)}
										<li>{(stageLabels[event] ?? m.task_unknown)()}</li>
									{/each}
								</ol>
							{:else if task.maintenance}
								<p class="text-[0.8125rem] bb-muted">{m.task_maintenance_logs()}</p>
							{:else}
								<p class="text-[0.8125rem] bb-muted">{m.task_no_logs()}</p>
							{/if}
						</div>
					</div>
				{/if}
			</section>
		{/if}
	</div>
</div>

<style>
	tr.is-current > :global(*) {
		background: var(--bb-selected);
	}
</style>
