<script lang="ts">
	import { displayTimezone } from '$lib/stores/timezone';
	import { onMount } from 'svelte';
	import { page } from '$app/state';
	import * as m from '../../../lib/paraglide/messages';
	import { getAccApi } from '$lib/netio';
	import { getOps, jobKey, remoteKey, runLiveAction, type JobControl } from '$lib/dash/ops';
	import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
	import {
		createReceiptSession,
		operationReceipt,
		type OperationReceipt
	} from '$lib/dash/operation-receipt';
	import { acc } from '$lib/dash/store';
	import { watchDashboard } from '$lib/dash/events';
	import Modal from '$lib/kline/Modal.svelte';
	import { fmtTime } from '$lib/dateutil';
	import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import { diagnosticFailure, readDiagnostics } from '$lib/dash/diagnostics';
	import { EmptyState, PageHeader, Panel, Skeleton } from '$lib/ui';
	import { fmtNum } from '$lib/format';

	interface StgyVer {
		name: string;
		version: number;
	}

	interface PairStgyTf {
		pair: string;
		strategy: string;
		tf: string;
		price: number;
		odNum: number;
		lastBarMS: number;
	}

	let selectedStrategy = $state('all');
	let selectedPair = $state('');
	let selectedTimeframe = $state('');
	let jobs = $state<PairStgyTf[]>([]);
	let stratList = $state<StgyVer[]>([]);
	let showJobEdit = $state(false);
	let canWrite = $state(false);
	let controls = $state<Record<string, JobControl>>({});
	let activeJob = $state<JobControl>();
	let draft = $state<Record<string, number | undefined>>({});
	let busy = $state(false);
	const receiptSession = createReceiptSession();
	let jobReceipt = $state<{
		key: string;
		action: 'params' | 'pause' | 'resume';
		result: OperationReceipt;
	}>();
	let receiptAction = $derived(
		jobReceipt?.action === 'params'
			? m.live_job_parameters()
			: jobReceipt?.action === 'pause'
				? m.live_pause_entry()
				: m.live_resume_entry()
	);
	let paramAttempt: { body: string; key: string } | undefined;
	let request = 0;
	let dashboardAccount: typeof $acc | undefined;
	const linked = $derived(
		readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams())
	);
	let jobsStatus = $state<'loading' | 'ready' | ReturnType<typeof diagnosticFailure>>('loading');
	function restoreSelection() {
		selectedStrategy = linked.strategy ?? 'all';
		selectedPair = linked.pair ?? '';
		selectedTimeframe = linked.tf ?? '';
	}

	$effect(restoreSelection);

	function selectStrategy(strategy: string) {
		selectedStrategy = strategy;
		selectedPair = '';
		selectedTimeframe = '';
	}

	// 一行一个任务（币对 + 周期 + 策略），按策略分组；每行都带各自的入场开关与参数
	const visibleJobs = $derived(
		jobs.filter(
			(job) =>
				(selectedStrategy === 'all' || job.strategy === selectedStrategy) &&
				(!selectedPair || selectedPair === job.pair) &&
				(!selectedTimeframe || selectedTimeframe === job.tf)
		)
	);
	const groups = $derived.by(() => {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch map inside $derived.by, not reactive state
		const byStrategy = new Map<string, PairStgyTf[]>();
		for (const job of visibleJobs) {
			const rows = byStrategy.get(job.strategy);
			if (rows) rows.push(job);
			else byStrategy.set(job.strategy, [job]);
		}
		return [...byStrategy]
			.sort(([a], [b]) => a.localeCompare(b))
			.map(([name, rows]) => ({
				name,
				version: stratList.find((item) => item.name === name)?.version,
				rows: rows.sort((a, b) => a.pair.localeCompare(b.pair) || a.tf.localeCompare(b.tf))
			}));
	});
	const strategyOptions = $derived(
		selectedStrategy === 'all' || stratList.some((item) => item.name === selectedStrategy)
			? stratList.map((item) => item.name)
			: [selectedStrategy, ...stratList.map((item) => item.name)]
	);

	async function loadData(isCurrent = () => true) {
		const account = $acc;
		const started = ++request;
		const [rsp, ops] = await Promise.all([getAccApi('/stg_jobs'), getOps()]);
		if (!isCurrent() || started !== request || account !== $acc) return;
		jobsStatus = rsp.code === 200 ? 'ready' : diagnosticFailure(rsp.code, rsp.msg);
		if (rsp.code === 200) {
			jobs = rsp.jobs ?? [];
			const strats: Record<string, number> = rsp.strats ?? {};
			const accountStrategies = new Set(jobs.map((job) => job.strategy));
			stratList = Object.entries(strats)
				.filter(([name]) => accountStrategies.has(name))
				.map(([name, version]) => ({
					name,
					version
				}));
		}
		canWrite = ops.code === 200 && ops.can_write === true;
		controls =
			ops.code === 200
				? Object.fromEntries((ops.jobs as JobControl[]).map((item) => [jobKey(item), item]))
				: {};
	}

	function editJobArgs(row: JobControl) {
		if (jobReceipt?.key === jobKey(row)) jobReceipt = undefined;
		activeJob = row;
		draft = Object.fromEntries(row.params.map((param) => [param.name, param.value]));
		showJobEdit = true;
	}

	async function saveParams() {
		if (!activeJob || busy || !canWrite) return;
		const { pair, tf, strategy, params } = activeJob;
		const key = jobKey(activeJob);
		const changes = params.filter((param) => draft[param.name] !== param.value);
		if (!changes.length) {
			showJobEdit = false;
			return;
		}
		const payload = {
			pair,
			tf,
			strategy,
			params: Object.fromEntries(changes.map((param) => [param.name, draft[param.name]]))
		};
		const body = JSON.stringify(payload);
		if (paramAttempt?.body !== body) paramAttempt = { body, key: remoteKey() };
		const isCurrent = receiptSession.capture();
		busy = true;
		try {
			const rsp = await runLiveAction('set_job_params', payload, paramAttempt.key);
			if (!isCurrent()) return;
			jobReceipt = { key, action: 'params', result: operationReceipt(rsp) };
			if (rsp.code !== 200) return;
			paramAttempt = undefined;
			showJobEdit = false;
			await loadData();
		} finally {
			busy = false;
		}
	}

	async function toggleJob(job: JobControl) {
		if (!canWrite || busy) return;
		const { pair, tf, strategy, enabled } = job;
		const isCurrent = receiptSession.capture();
		busy = true;
		try {
			const rsp = await runLiveAction(
				'set_job_enabled',
				{ pair, tf, strategy, enabled: !enabled },
				remoteKey()
			);
			if (!isCurrent()) return;
			jobReceipt = {
				key: jobKey(job),
				action: enabled ? 'pause' : 'resume',
				result: operationReceipt(rsp)
			};
			await loadData();
		} finally {
			busy = false;
		}
	}

	onMount(() => {
		const unsubscribeReceipts = acc.subscribe((account) => {
			if (!receiptSession.select(account)) return;
			jobReceipt = undefined;
			canWrite = false;
			showJobEdit = false;
			activeJob = undefined;
			paramAttempt = undefined;
		});
		const stop = watchDashboard(['jobs'], async (_, isCurrent) => {
			if (dashboardAccount !== $acc) {
				dashboardAccount = $acc;
				restoreSelection();
				jobs = [];
				stratList = [];
				canWrite = false;
				controls = {};
				showJobEdit = false;
				activeJob = undefined;
				paramAttempt = undefined;
			}
			await loadData(isCurrent);
		});
		return () => {
			request++;
			receiptSession.select();
			unsubscribeReceipts();
			stop();
		};
	});
</script>

<Modal title={m.live_job_parameters()} bind:show={showJobEdit} width={520} buttons={[]}>
	{#if activeJob}
		<p class="mb-3 text-[0.8125rem] bb-muted wrap-anywhere">
			{activeJob.pair} · {activeJob.tf} · {activeJob.strategy}
		</p>
		<form
			class="flex flex-col gap-3"
			onsubmit={(event) => {
				event.preventDefault();
				saveParams();
			}}
		>
			<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
				{#each activeJob.params as param (param.name)}
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted wrap-anywhere">{param.name}</span>
						<input
							class="input input-sm w-full"
							placeholder={`${param.min}–${param.max}`}
							title={m.dashm_param_range({ min: param.min, max: param.max })}
							aria-invalid={draft[param.name] !== undefined &&
							draft[param.name] !== null &&
							(draft[param.name]! < param.min || draft[param.name]! > param.max)
								? 'true'
								: undefined}
							type="number"
							min={param.min}
							max={param.max}
							step={param.integer ? 1 : 'any'}
							bind:value={draft[param.name]}
							required
						/>
						{#if draft[param.name] !== undefined && draft[param.name] !== null && (draft[param.name]! < param.min || draft[param.name]! > param.max)}
							<span class="text-xs text-error"
								>{m.dashm_param_range({ min: param.min, max: param.max })}</span
							>
						{/if}
					</label>
				{/each}
			</div>
			<OperationReceiptView
				receipt={jobReceipt?.key === jobKey(activeJob) ? jobReceipt?.result : undefined}
				action={receiptAction}
				success={m.save_success()}
			/>
			<div class="flex justify-end gap-2">
				<button class="btn btn-sm btn-ghost" type="button" onclick={() => (showJobEdit = false)}
					>{m.cancel()}</button
				>
				<button class="btn btn-sm btn-primary" type="submit" disabled={busy || !canWrite}
					>{m.save()}</button
				>
			</div>
		</form>
	{/if}
</Modal>

{#snippet jobState(control: (typeof controls)[string] | undefined)}
	{#if control}
		<span class="badge badge-soft badge-sm {control.enabled ? 'badge-success' : 'badge-warning'}">
			{control.enabled ? m.live_entry_enabled() : m.live_entry_paused()}
		</span>
	{:else}
		<span class="bb-subtle">-</span>
	{/if}
{/snippet}

{#snippet jobActions(
	item: (typeof visibleJobs)[number],
	control: (typeof controls)[string] | undefined
)}
	{#if canWrite && control}
		<div class="flex justify-end gap-1 whitespace-nowrap">
			{#if control.can_edit}
				<button class="btn btn-ghost btn-xs" disabled={busy} onclick={() => editJobArgs(control)}
					>{m.edit()}</button
				>
			{/if}
			{#if control.can_toggle}
				<button
					class="btn btn-ghost btn-xs {control.enabled ? 'text-warning' : 'text-success'}"
					disabled={busy}
					onclick={() => toggleJob(control)}
				>
					{control.enabled ? m.live_pause_entry() : m.live_resume_entry()}
				</button>
			{/if}
		</div>
	{/if}
	{#if (!showJobEdit || !activeJob || jobKey(activeJob) !== jobKey(item)) && jobReceipt?.key === jobKey(item)}
		<div class="min-w-48 text-left">
			<OperationReceiptView
				receipt={jobReceipt?.result}
				action={receiptAction}
				success={jobReceipt?.action === 'params'
					? m.save_success()
					: jobReceipt?.action === 'pause'
						? m.live_entry_paused()
						: m.live_entry_enabled()}
			/>
		</div>
	{/if}
{/snippet}

<div class="bb-page">
	<PageHeader title={m.strat_job()}>
		{#snippet meta()}
			{#if jobsStatus === 'ready'}<span class="badge badge-soft badge-sm tabular-nums"
					>{visibleJobs.length}</span
				>{/if}
		{/snippet}
		<DiagnosticLinks
			current="strat_job"
			selection={{
				strategy: selectedStrategy === 'all' ? undefined : selectedStrategy,
				pair: selectedPair || undefined,
				tf: selectedTimeframe || undefined
			}}
		/>
	</PageHeader>

	<Panel flush>
		{#snippet actions()}
			{#if selectedPair || selectedTimeframe}
				<span class="badge badge-soft gap-1 wrap-anywhere">
					{[selectedPair, selectedTimeframe].filter(Boolean).join(' · ')}
				</span>
				<button
					type="button"
					class="btn btn-ghost btn-xs"
					onclick={() => selectStrategy(selectedStrategy)}
				>
					{m.palette_clear_filter()}
				</button>
			{/if}
			<select
				class="select select-sm w-56 max-w-full"
				aria-label={m.strategy()}
				title={selectedStrategy === 'all' ? m.strategy() : selectedStrategy}
				value={selectedStrategy}
				onchange={(event) => selectStrategy(event.currentTarget.value)}
			>
				<option value="all">{m.strategy()}: {m.all()}</option>
				{#each strategyOptions as name (name)}
					<option value={name}>{name}</option>
				{/each}
			</select>
		{/snippet}

		{#if jobsStatus === 'loading'}
			<Skeleton variant="rows" rows={4} cols={6} />
		{:else if jobsStatus !== 'ready'}
			<div class="px-4 py-6"><DiagnosticError state={jobsStatus} /></div>
		{:else if !groups.length}
			<EmptyState
				icon="square-stack-3"
				title={m.dashm_jobs_empty_title()}
				description={m.dashm_jobs_empty_desc()}
			>
				{#if selectedStrategy !== 'all' || selectedPair || selectedTimeframe}
					<button type="button" class="btn btn-sm" onclick={() => selectStrategy('all')}
						>{m.palette_clear_filter()}</button
					>
				{/if}
			</EmptyState>
		{:else}
			<table class="table table-sm">
				<thead>
					<tr>
						<th>{m.pair()}</th>
						<th>{m.timeframe()}</th>
						<th class="num">{m.price()}</th>
						<th class="num">{m.order_num()}</th>
						<th title={$displayTimezone}>{m.recent_time()}</th>
						<th class="max-md:hidden">{m.status()}</th>
						<th>{m.live_job_parameters()}</th>
						<th class="w-0 max-md:hidden"><span class="sr-only">{m.actions()}</span></th>
					</tr>
				</thead>
				{#each groups as group (group.name)}
					<tbody>
						<tr class="bb-group-row">
							<th colspan="8" scope="rowgroup">
								<span class="text-[0.8125rem] font-semibold text-base-content wrap-anywhere"
									>{group.name}</span
								>
								{#if group.version !== undefined}<span class="ml-1.5 font-normal bb-subtle"
										>v{group.version}</span
									>{/if}
								<span class="ml-3 font-normal bb-subtle"
									>{m.dashm_jobs_count({ num: group.rows.length })}</span
								>
								{#if group.rows.filter((row) => controls[jobKey(row)]?.enabled === false).length}
									<span class="ml-2 font-normal text-warning"
										>{m.dashm_jobs_paused_count({
											num: group.rows.filter((row) => controls[jobKey(row)]?.enabled === false)
												.length
										})}</span
									>
								{/if}
							</th>
						</tr>
						{#each group.rows as item (jobKey(item))}
							{@const control = controls[jobKey(item)]}
							<tr class="group">
								<td>
									<div class="font-medium">{item.pair}</div>
									<div class="md:hidden flex flex-col items-start gap-1 py-1">
										{@render jobState(control)}
										{@render jobActions(item, control)}
									</div>
									<div
										class="opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100 max-md:opacity-100"
									>
										<DiagnosticLinks
											current="strat_job"
											compact
											targets={['order', 'kline', 'series']}
											selection={{
												pair: item.pair,
												tf: item.tf || undefined,
												strategy: item.strategy || undefined,
												sid: undefined,
												order_id: undefined
											}}
										/>
									</div>
								</td>
								<td class="bb-muted">{item.tf}</td>
								<td class="num">{fmtNum(item.price, { digits: 8 })}</td>
								<td class="num">{fmtNum(item.odNum, { digits: 0 })}</td>
								<td class="whitespace-nowrap">
									{item.lastBarMS ? fmtTime(item.lastBarMS, $displayTimezone) : '-'}
								</td>
								<td class="max-md:hidden">
									{@render jobState(control)}
								</td>
								<td class="max-w-[22rem]">
									{#if control?.params.length}
										<div
											class="flex max-h-[3.25rem] flex-wrap gap-x-3 gap-y-0.5 overflow-hidden font-mono text-xs bb-muted"
											title={control.params
												.map((param) => `${param.name}=${param.value}`)
												.join('\n')}
										>
											{#each control.params as param (param.name)}
												<span class="whitespace-nowrap">{param.name}={param.value}</span>
											{/each}
										</div>
									{:else}
										<span class="bb-subtle">-</span>
									{/if}
								</td>
								<td class="text-right max-md:hidden">
									{@render jobActions(item, control)}
								</td>
							</tr>
						{/each}
					</tbody>
				{/each}
			</table>
		{/if}
	</Panel>
</div>

<style>
	.bb-group-row > th {
		background: var(--color-base-200);
		text-transform: none;
		letter-spacing: 0;
	}
</style>
