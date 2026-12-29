<script lang="ts">
	import { displayTimezone } from '$lib/stores/timezone';
	import { onMount } from 'svelte';
	import { getApi, postApi } from '$lib/netio';
	import { alerts } from '$lib/stores/alerts';
	import {
		cancelBacktest,
		cancelled,
		compareLimit,
		isActive,
		type BacktestTask as BtTask
	} from '$lib/backtest/api';
	import * as m from '$lib/paraglide/messages.js';
	import { goto } from '$app/navigation';
	import { showPairs } from '$lib/dev/common';
	import { fmtDateStr } from '$lib/dateutil';
	import Icon from '$lib/Icon.svelte';
	import LinePath from '$lib/LinePath.svelte';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { modals } from '$lib/stores/modals';
	import type { StrVal } from '$lib/common';
	import { PageHeader, Panel, EmptyState } from '$lib/ui';

	import { taskReport, reportIdentity, legacyMetric, riskMetric } from '$lib/results/report';

	let tasks = $state<BtTask[]>([]);
	let strats = $state<StrVal[]>([]);
	let periods = $state<string[]>([]);
	let ranges = $state<string[]>([]);

	let selectedStrat = $state('');
	let selectedPeriod = $state('');
	let selectedRange = $state<string | null>(null);
	let hasPrev = $state(false);
	let hasNext = $state(true);
	let loading = $state(false);
	let loaded = $state(false);
	let loadError = $state('');
	// 展开的行（查看次要指标与备注）和展开的批次
	let expandedRows = $state<number[]>([]);
	let expandedBatches = $state<string[]>([]);
	const filtered = $derived(!!selectedStrat || !!selectedPeriod || selectedRange !== null);
	const columnCount = 14;
	// 按指标从优到劣排序；空串为按时间倒序（默认）
	type SortKey = '' | 'steady' | 'sharpe' | 'profit';
	let sortKey = $state<SortKey>('');

	let selectedTasks = $state<BtTask[]>([]);
	const pageSelected = $derived(
		tasks.length > 0 && tasks.every((task) => selectedTasks.some((item) => item.id === task.id))
	);
	const compareUrl = $derived(
		selectedTasks.length >= 2 && selectedTasks.length <= compareLimit
			? localizeHref(`/backtest/compare?ids=${selectedTasks.map((task) => task.id).join(',')}`)
			: ''
	);
	const groups = $derived.by(() => {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch value inside a pure computation, not reactive state
		const batches = new Map<string, BtTask[]>();
		const result: { batchId?: string; tasks: BtTask[] }[] = [];
		for (const task of tasks) {
			if (!task.batchId) {
				result.push({ tasks: [task] });
			} else {
				let batch = batches.get(task.batchId);
				if (!batch) {
					batch = [];
					batches.set(task.batchId, batch);
					result.push({ batchId: task.batchId, tasks: batch });
				}
				batch.push(task);
			}
		}
		return result;
	});
	let pageCursor: string | undefined;
	let nextCursor = '';
	let fetching = false;
	let requestSequence = 0;
	let cancelling = $state<number[]>([]);

	let pageSize = 12;

	let editingTask = $state<BtTask | null>(null);
	let editingNote = $state('');

	onMount(() => {
		void loadOptions();
		const timer = setInterval(() => {
			if (!fetching && tasks.some((task) => isActive(task.status)))
				void doFetchTasks(pageCursor, false);
		}, 3000);
		return () => clearInterval(timer);
	});

	async function loadOptions() {
		const rsp = await getApi('/dev/bt_options');
		if (rsp.code != 200) {
			console.error('load options failed', rsp);
			alerts.error(rsp.msg || 'load options failed');
			return;
		}
		strats = rsp.strats || [];
		periods = rsp.periods || [];
		ranges = rsp.ranges || [];
	}

	async function loadPage(next: boolean) {
		console.log('fetch tasks on load page', next);
		if (next) {
			await fetchTasks(nextCursor);
		} else {
			await fetchTasks();
		}
	}

	async function fetchTasks(cursor?: string) {
		if (loading) return;
		await doFetchTasks(cursor, true);
	}

	async function doFetchTasks(cursor?: string, show: boolean = true) {
		const request = ++requestSequence;
		fetching = true;
		if (show) loading = true;
		const rsp = await getApi('/dev/bt_tasks', {
			mode: 'backtest',
			strat: selectedStrat,
			period: selectedPeriod,
			range: selectedRange,
			assets: true,
			sort: sortKey || undefined,
			limit: pageSize,
			cursor
		});
		if (request !== requestSequence) return;
		fetching = false;
		loading = false;
		if (rsp.code != 200) {
			console.error('load backtest tasks failed', rsp);
			if (show) {
				if (loaded) alerts.error(rsp.msg || 'load backtest tasks failed');
				else loadError = rsp.msg || m.bt_backend_hint();
			}
			return;
		}
		loaded = true;
		loadError = '';
		tasks = rsp.items ?? [];
		pageCursor = cursor;
		nextCursor = rsp.next_cursor ?? '';
		hasPrev = !!cursor;
		hasNext = !!nextCursor;
	}

	function batchParamsText(params: Record<string, unknown>) {
		const items = Object.entries(params).map(([key, value]) => `${key} = ${value}`);
		return items.length > 3
			? `${items.slice(0, 3).join(', ')} +${items.length - 3}`
			: items.join(', ');
	}

	function profitText(value: number | undefined, unified: boolean) {
		const text = legacyMetric(value, unified, 1, '%');
		return value !== undefined && value > 0 && text !== '-' ? `+${text}` : text;
	}

	function showStrats(name: string) {
		if (name.includes(',')) {
			const parts = name.split(',');
			return parts[0] + ' & ' + (parts.length - 1) + ' More';
		}
		return name;
	}

	function taskError(task: BtTask) {
		const report = taskReport(task).report;
		return report?.Errors?.join('; ') || task.info || report?.Status || '-';
	}

	// 主表之外的次要字段，展开行时显示
	function taskFacts(task: BtTask): [string, string][] {
		const metadata = taskReport(task);
		const identity = metadata.report ? reportIdentity(metadata.report) : null;
		const isUnified = metadata.unified || !!task.engines?.includes('factor');
		const facts: [string, string][] = [
			[m.result_engine(), identity?.engines || task.engines?.join(', ') || 'time_series']
		];
		const executionMode = identity?.modes || task.executionMode || '-';
		if (executionMode !== '-') facts.push([m.result_execution_mode(), executionMode]);
		if (identity) facts.push([m.result_account_id(), identity.accounts]);
		if (task.status === 3) {
			facts.push(
				[m.sortino_ratio(), legacyMetric(task.sortinoRatio, isUnified, 2)],
				[m.steady_score(), steadyText(task, isUnified)],
				[m.ulcer_index(), riskMetric(task.ulcerIndex, '%', isUnified)],
				[
					m.leverage(),
					(task.leverage ?? 0) > 1 ? legacyMetric(task.leverage, isUnified, undefined, 'x') : '-'
				],
				[m.init_amount(), legacyMetric(task.walletAmount, isUnified)],
				[m.stake_amount(), legacyMetric(task.stakeAmount, isUnified)]
			);
			if (!isUnified) {
				facts.push(
					[m.max_open_orders(), String(task.maxOpenOrders || '-')],
					[m.bar_num(), String(task.barNum || '-')],
					[m.max_drawdown_val(), task.maxDrawDownVal?.toFixed(2) || '-'],
					[m.show_drawdown_val(), task.showDrawDownVal?.toFixed(2) || '-'],
					[m.show_drawdown(), (task.showDrawDownPct?.toFixed(2) || '-') + '%'],
					[m.tot_fee(), task.totFee?.toFixed(2) || '-']
				);
			}
		}
		return facts;
	}

	$effect(() => {
		// 读取三个筛选值以建立依赖，任一变化都立即重新请求；过期的响应由 requestSequence 丢弃
		void [selectedStrat, selectedPeriod, selectedRange, sortKey];
		setTimeout(() => {
			void doFetchTasks(undefined, true);
		}, 0);
	});

	function sortBy(key: SortKey) {
		sortKey = sortKey === key ? '' : key;
	}

	function steadyText(task: BtTask, unified: boolean) {
		const value = task.steadyScore;
		return unified || value == null || !Number.isFinite(value) ? '-' : value.toFixed(3);
	}

	function clearFilters() {
		selectedStrat = '';
		selectedPeriod = '';
		selectedRange = null;
	}

	function clickTask(task: BtTask) {
		if (!task.path) {
			alerts.warning(m.bt_result_not_exist());
		} else {
			goto(localizeHref(`/backtest/item?id=${task.id}`));
		}
	}

	function toggleTaskSelection(task: BtTask) {
		if (selectedTasks.some((t) => t.id === task.id)) {
			selectedTasks = selectedTasks.filter((t) => t.id !== task.id);
		} else {
			selectedTasks = [...selectedTasks, task];
		}
	}

	function togglePageSelection() {
		if (pageSelected) {
			selectedTasks = selectedTasks.filter((item) => !tasks.some((task) => task.id === item.id));
		} else {
			selectedTasks = [
				...selectedTasks,
				...tasks.filter((task) => !selectedTasks.some((item) => item.id === task.id))
			];
		}
	}

	function toggleRow(id: number) {
		expandedRows = expandedRows.includes(id)
			? expandedRows.filter((item) => item !== id)
			: [...expandedRows, id];
	}

	function toggleBatch(id: string) {
		expandedBatches = expandedBatches.includes(id)
			? expandedBatches.filter((item) => item !== id)
			: [...expandedBatches, id];
	}

	async function cancelTask(task: BtTask) {
		if (!(await modals.confirm(m.bt_confirm_cancel({ id: task.id })))) return;
		cancelling = [...cancelling, task.id];
		const result = await cancelBacktest(task.id);
		cancelling = cancelling.filter((id) => id !== task.id);
		if (result.code !== 200) {
			alerts.error(result.msg || m.bt_request_failed());
			return;
		}
		const current = tasks.find((item) => item.id === task.id);
		if (current) current.status = cancelled;
	}

	async function delActiveReports() {
		const delNum = selectedTasks.length;
		if (delNum == 0) {
			return;
		}
		const ok = await modals.confirm(m.confirm_delete_n({ src: delNum }));
		if (!ok) return;
		const ids = selectedTasks.map((t) => t.id);
		const rsp = await postApi('/dev/del_bt_reports', { ids });
		if (rsp.code != 200) {
			alerts.error(rsp.msg || 'Failed to delete reports');
			return;
		}
		if (rsp.fail) {
			// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
			alerts.warning(m.delete_result(rsp as any));
		} else {
			// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
			alerts.success(m.delete_result(rsp as any));
		}
		if (rsp.success) {
			selectedTasks = [];
			await fetchTasks();
		}
	}

	function isTaskSelected(task: BtTask) {
		return selectedTasks.some((t) => t.id === task.id);
	}

	function openNoteDialog(e: Event, task: BtTask) {
		e.stopPropagation();
		editingTask = task;
		editingNote = task.note || '';
		if (!expandedRows.includes(task.id)) expandedRows = [...expandedRows, task.id];
	}

	function closeNoteDialog() {
		editingTask = null;
		editingNote = '';
	}

	async function saveNote() {
		if (!editingTask) return;

		const rsp = await postApi('/dev/update_note', {
			task_id: editingTask.id,
			note: editingNote
		});

		if (rsp.code != 200) {
			alerts.error(rsp.msg || 'Failed to update note');
			return;
		}

		editingTask.note = editingNote;
		// 列表可能已被自动刷新替换，同步更新当前行
		const current = tasks.find((item) => item.id === editingTask?.id);
		if (current) current.note = editingNote;
		closeNoteDialog();
	}
</script>

<svelte:head><title>{m.backtest()} · Banbot</title></svelte:head>

{#snippet statusBadge(task: BtTask)}
	{#if task.status === 3}
		<span class="badge badge-sm badge-soft badge-success">{m.bt_completed()}</span>
		{#if task.no_data}<span
				class="badge badge-sm badge-soft badge-error"
				title={m.ux19_no_bars_desc()}>{m.ux19_no_bars_title()}</span
			>{:else if task.orderNum === 0}<span
				class="badge badge-sm badge-soft badge-warning"
				title={m.ux19_no_orders_title()}>{m.ux19_no_orders_badge()}</span
			>{/if}
	{:else if task.status === cancelled}
		<span class="badge badge-sm badge-ghost">{m.bt_cancelled()}</span>
	{:else if task.status === 6}
		<a
			class="badge badge-sm badge-soft badge-warning"
			href={localizeHref(`/tasks?id=${task.id}`)}
			onclick={(event) => event.stopPropagation()}>{m.task_interrupted()}</a
		>
	{:else if task.status === 4}
		<span class="badge badge-sm badge-soft badge-error" title={taskError(task)}
			>{m.bt_failed()}</span
		>
	{:else if task.status === 1}
		<span class="badge badge-sm badge-ghost">{m.pending()}</span>
	{:else}
		<span
			class="badge badge-sm badge-soft badge-info tabular-nums"
			role="progressbar"
			aria-label={m.task_progress()}
			aria-valuenow={Math.round((task.progress || 0) * 100)}
			aria-valuemin="0"
			aria-valuemax="100"
		>
			{m.running()}
			{((task.progress || 0) * 100).toFixed(0)}%
		</span>
	{/if}
{/snippet}

{#snippet statusCell(task: BtTask)}
	{@render statusBadge(task)}
	{#if isActive(task.status)}
		<button
			class="btn btn-ghost btn-xs btn-square align-middle"
			disabled={cancelling.includes(task.id)}
			aria-label={m.bt_cancel_task()}
			title={m.bt_cancel_task()}
			onclick={() => void cancelTask(task)}
		>
			<Icon name="x" class="size-3.5" />
		</button>
	{/if}
{/snippet}

{#snippet taskRow(task: BtTask, nested: boolean)}
	{@const metadata = taskReport(task)}
	{@const isUnified = metadata.unified || !!task.engines?.includes('factor')}
	{@const done = task.status === 3}
	{@const selected = isTaskSelected(task)}
	{@const expanded = expandedRows.includes(task.id)}
	<tr class="cursor-pointer" class:is-selected={selected} onclick={() => clickTask(task)}>
		<td class="w-8" onclick={(event) => event.stopPropagation()}>
			<input
				type="checkbox"
				class="checkbox checkbox-xs"
				checked={selected}
				aria-label={m.bt_select_row({ id: task.id })}
				onchange={() => toggleTaskSelection(task)}
			/>
		</td>
		<td class="w-8 px-0!" onclick={(event) => event.stopPropagation()}>
			<button
				class="btn btn-ghost btn-xs btn-square"
				aria-expanded={expanded}
				aria-label={expanded ? m.bt_row_collapse() : m.bt_row_expand()}
				title={expanded ? m.bt_row_collapse() : m.bt_row_expand()}
				onclick={() => toggleRow(task.id)}
			>
				<Icon name={expanded ? 'chevron-down' : 'chevron-right'} class="size-3.5" />
			</button>
		</td>
		<td
			class="max-w-[16.5rem] min-w-44 sm:max-w-64 xl:max-w-96 2xl:max-w-[28rem]"
			class:nested-cell={nested}
		>
			<div class="flex items-baseline gap-2">
				{#if task.path}
					<a
						class="truncate font-medium hover:underline"
						title={task.strats}
						href={localizeHref(`/backtest/item?id=${task.id}`)}
						onclick={(event) => event.stopPropagation()}>{showStrats(task.strats)}</a
					>
				{:else}
					<span class="truncate font-medium" title={task.strats}>{showStrats(task.strats)}</span>
				{/if}
				<span class="bb-subtle shrink-0 text-xs tabular-nums">#{task.id}</span>
			</div>
			<p class="bb-muted truncate text-xs" title={`${task.periods} · ${task.pairs}`}>
				{task.periods} · {showPairs(task.pairs)}
			</p>
			{#if task.batchParams}
				<p
					class="bb-muted truncate text-xs"
					title={Object.entries(task.batchParams)
						.map(([key, value]) => `${key} = ${value}`)
						.join(', ')}
				>
					{batchParamsText(task.batchParams)}
				</p>
			{/if}
			{#if task.status === 4}
				<p class="truncate text-xs text-error" title={taskError(task)}>{taskError(task)}</p>
			{/if}
			<!-- 手机宽度：状态与收益率并入标识列，其余列横向滚动 -->
			<!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
			<div
				class="mt-1 flex items-center gap-2 sm:hidden"
				onclick={(event) => {
					if (isActive(task.status)) event.stopPropagation();
				}}
			>
				{@render statusCell(task)}
				{#if done}
					<span
						class="ml-auto text-xs font-medium tabular-nums whitespace-nowrap"
						class:up={!isUnified && task.profitRate > 0}
						class:down={!isUnified && task.profitRate < 0}
					>
						<span class="bb-subtle font-normal">{m.profit_rate()}</span>
						{profitText(task.profitRate, isUnified)}
					</span>
				{/if}
			</div>
		</td>
		<td class="whitespace-nowrap">
			{fmtDateStr(task.startAt, 'YYYY-MM-DD', 'UTC')} – {fmtDateStr(
				task.stopAt,
				'YYYY-MM-DD',
				'UTC'
			)}
		</td>
		<td
			class="whitespace-nowrap max-sm:hidden"
			onclick={(event) => {
				if (isActive(task.status)) event.stopPropagation();
			}}
		>
			{@render statusCell(task)}
		</td>
		<td class="col-equity">
			{#if task.reals && task.reals.length > 0}
				<div class="relative h-6 w-20" title={m.bt_equity_legend()}>
					<LinePath
						reals={task.reals}
						used={task.used || []}
						width={80}
						height={24}
						realsColor="var(--bb-link)"
						usedColor="var(--bb-subtle)"
						strokeWidth={1.25}
						className="opacity-100!"
					/>
				</div>
			{/if}
		</td>
		<td
			class="num font-medium max-sm:hidden"
			class:up={done && !isUnified && task.profitRate > 0}
			class:down={done && !isUnified && task.profitRate < 0}
		>
			{done ? profitText(task.profitRate, isUnified) : '-'}
		</td>
		<td class="num">{done ? legacyMetric(task.maxDrawdown, isUnified, 1, '%') : '-'}</td>
		<td class="num font-medium" title={m.steady_score_hint()}>
			{done ? steadyText(task, isUnified) : '-'}
		</td>
		<td class="num">{done ? legacyMetric(task.sharpe, isUnified, 2) : '-'}</td>
		<td class="num">{done ? legacyMetric(task.winRate, isUnified, 1, '%') : '-'}</td>
		<td class="num">{done ? legacyMetric(task.orderNum, isUnified) : '-'}</td>
		<td
			class="whitespace-nowrap leading-tight"
			title={fmtDateStr(task.createAt, 'YYYY-MM-DD HH:mm:ss', $displayTimezone)}
		>
			<span class="block">{fmtDateStr(task.createAt, 'YYYY-MM-DD', $displayTimezone)}</span>
			<span class="bb-subtle block text-xs"
				>{task.createAt ? fmtDateStr(task.createAt, 'HH:mm:ss', $displayTimezone) : ''}</span
			>
		</td>
		<td class="col-note max-w-48" onclick={(event) => event.stopPropagation()}>
			<button
				class="note-cell"
				class:bb-subtle={!task.note}
				title={task.note || m.edit_note()}
				onclick={(e) => openNoteDialog(e, task)}
			>
				{#if task.note}{task.note}{:else}<span class="inline-flex items-center gap-1"
						><Icon name="plus" class="size-3" />{m.bt_note()}</span
					>{/if}
			</button>
		</td>
	</tr>
	{#if expanded}
		<tr class="detail-row">
			<td colspan={columnCount}>
				<div
					class="grid gap-x-10 gap-y-3 py-1 pl-16 lg:grid-cols-[minmax(0,3fr)_minmax(16rem,1fr)]"
				>
					<div class="flex min-w-0 flex-col gap-3">
						<dl class="fact-grid">
							{#each taskFacts(task) as [label, value] (label)}
								<div class="min-w-0">
									<dt>{label}</dt>
									<dd>{value}</dd>
								</div>
							{/each}
						</dl>
						{#if metadata.report?.Results?.some((result) => result.Engine === 'factor')}
							<ul class="flex flex-col gap-1 text-xs">
								{#each metadata.report.Results || [] as result, resultIndex (resultIndex)}
									{#if result.Engine === 'factor'}
										<li class="flex flex-wrap gap-x-3 gap-y-1">
											<span class="font-medium break-all">{result.StrategyID}</span>
											<span class="bb-muted">{m.result_decisions()}: {result.Decisions}</span>
											<span class={result.Unresolved > 0 ? 'text-error' : 'bb-muted'}
												>{m.result_unresolved()}: {result.Unresolved}</span
											>
										</li>
									{/if}
								{/each}
							</ul>
						{/if}
						<dl class="bb-dl text-xs!">
							<dt>{m.strategy()}</dt>
							<dd>{task.strats}</dd>
							<dt>{m.time_period()}</dt>
							<dd>{task.periods || '-'}</dd>
							<dt>{m.symbol()}</dt>
							<dd>{task.pairs || '-'}</dd>
							<dt>{m.bt_result_path()}</dt>
							<dd class="font-mono">{task.path ? `$/backtest/${task.path}` : '-'}</dd>
							{#if task.status === 4}
								<dt>{m.bt_error()}</dt>
								<dd class="whitespace-pre-wrap text-error">
									{metadata.report?.Errors?.join('\n') || task.info || '-'}
								</dd>
							{/if}
						</dl>
					</div>
					<div class="flex min-w-0 flex-col gap-1.5">
						<span class="bb-subtle text-xs">{m.bt_note()}</span>
						{#if editingTask?.id === task.id}
							<!-- svelte-ignore a11y_autofocus -->
							<textarea
								class="textarea textarea-sm w-full"
								rows="3"
								bind:value={editingNote}
								autofocus
								placeholder={m.enter_note()}
								aria-label={m.edit_note()}
								onkeydown={(event) => {
									if (event.key === 'Escape') closeNoteDialog();
									if (event.key === 'Enter' && (event.metaKey || event.ctrlKey)) void saveNote();
								}}
							></textarea>
							<div class="flex justify-end gap-2">
								<button class="btn btn-xs btn-ghost" onclick={closeNoteDialog}>{m.cancel()}</button>
								<button class="btn btn-xs" onclick={saveNote}>{m.save()}</button>
							</div>
						{:else}
							<p
								class="text-[0.8125rem] whitespace-pre-wrap break-words"
								class:bb-muted={!task.note}
							>
								{task.note || '-'}
							</p>
							<button
								class="btn btn-xs btn-ghost self-start"
								onclick={(e) => openNoteDialog(e, task)}>{m.edit_note()}</button
							>
						{/if}
					</div>
				</div>
			</td>
		</tr>
	{/if}
{/snippet}

{#snippet sortHead(key: 'steady' | 'sharpe' | 'profit', label: string, extra = '', hint = '')}
	<th class="num {extra}" aria-sort={sortKey === key ? 'descending' : undefined}>
		<button
			type="button"
			class="inline-flex items-center gap-0.5 hover:text-base-content"
			class:text-base-content={sortKey === key}
			title={hint ? `${hint}\n${m.bt_sort_metric()}` : m.bt_sort_metric()}
			onclick={() => sortBy(key)}
		>
			{label}<Icon name="chevron-down" class="size-3 {sortKey === key ? '' : 'opacity-30'}" />
		</button>
	</th>
{/snippet}

<div class="bb-page">
	<PageHeader title={m.backtest()}>
		{#snippet actions()}
			<button
				class="btn btn-sm btn-ghost btn-square"
				disabled={loading}
				onclick={() => fetchTasks()}
				aria-label={m.refresh()}
				title={m.refresh()}
			>
				{#if loading}<span class="loading loading-spinner loading-xs"></span>{:else}<Icon
						name="refresh"
						class="size-4"
					/>{/if}
			</button>
			{#if compareUrl}
				<a class="btn btn-sm" href={compareUrl}
					><Icon name="compare" class="size-4" />{m.bt_compare()}</a
				>
			{:else}
				<button class="btn btn-sm" disabled title={m.bt_compare_limit()}
					><Icon name="compare" class="size-4" />{m.bt_compare()}</button
				>
			{/if}
			<a class="btn btn-sm btn-primary" href={localizeHref('/backtest/new')}
				><Icon name="play" class="size-4" />{m.run_backtest()}</a
			>
		{/snippet}
		<div class="bb-toolbar">
			<select
				class="select select-sm w-auto max-w-full"
				aria-label={m.strategy()}
				bind:value={selectedStrat}
			>
				<option value="">{m.all_strats()}</option>
				{#each strats as item, _i (_i)}
					<option value={item.str}>{item.str} ({item.val})</option>
				{/each}
			</select>
			<select
				class="select select-sm w-auto max-w-full"
				aria-label={m.time_period()}
				bind:value={selectedPeriod}
			>
				<option value="">{m.all_periods()}</option>
				{#each periods as period, _i (_i)}
					<option value={period}>{period}</option>
				{/each}
			</select>
			<select
				class="select select-sm w-auto max-w-full"
				aria-label={m.time_range()}
				bind:value={selectedRange}
			>
				<option value={null}>{m.all_ranges()} (UTC)</option>
				{#each ranges as range, _i (_i)}
					<option value={range}>{range} (UTC)</option>
				{/each}
			</select>
			{#if filtered}
				<button class="btn btn-sm btn-ghost" onclick={clearFilters}
					><Icon name="x" class="size-3.5" />{m.palette_clear_filter()}</button
				>
			{/if}
		</div>
	</PageHeader>

	<p class="sr-only" role="status">
		{loaded ? m.a11y_tasks_active({ count: tasks.filter((t) => isActive(t.status)).length }) : ''}
	</p>

	<Panel title={m.backtest_history()} count={loaded ? tasks.length : undefined} flush>
		{#snippet actions()}
			{#if selectedTasks.length}
				<span class="text-[0.8125rem] font-medium tabular-nums" role="status"
					>{m.bt_selected_count({ count: selectedTasks.length })}</span
				>
				{#if selectedTasks.length > compareLimit}
					<span class="text-xs text-warning">{m.bt_compare_limit()}</span>
				{/if}
				<button class="btn btn-xs btn-ghost" onclick={() => (selectedTasks = [])}
					>{m.bt_clear_selection()}</button
				>
				<button class="btn btn-xs btn-outline btn-error" onclick={delActiveReports}
					><Icon name="trash" class="size-3.5" />{m.delete_()}</button
				>
			{/if}
		{/snippet}

		{#if loadError}
			<EmptyState tone="error" icon="alert" title={m.bt_list_failed()} description={loadError}>
				<button class="btn btn-sm" onclick={() => doFetchTasks(undefined, true)}
					>{m.palette_retry()}</button
				>
			</EmptyState>
		{:else if !loaded}
			<div class="flex flex-col gap-3 p-4" role="status" aria-label={m.loading()}>
				{#each [...Array(6).keys()] as index (index)}
					<div class="flex gap-4">
						<div class="skeleton h-4 w-40"></div>
						<div class="skeleton h-4 w-16"></div>
						<div class="skeleton h-4 w-32"></div>
						<div class="skeleton h-4 flex-1"></div>
					</div>
				{/each}
			</div>
		{:else if !tasks.length}
			{#if filtered}
				<EmptyState
					icon="filter"
					title={m.bt_empty_filtered()}
					description={m.bt_empty_filtered_desc()}
				>
					<button class="btn btn-sm" onclick={clearFilters}>{m.palette_clear_filter()}</button>
				</EmptyState>
			{:else}
				<EmptyState icon="flask" title={m.bt_empty_title()} description={m.bt_empty_desc()}>
					<a class="btn btn-sm" href={localizeHref('/backtest/new')}>{m.run_backtest()}</a>
				</EmptyState>
			{/if}
		{:else}
			<table class="table table-sm" class:is-loading={loading}>
				<thead>
					<tr>
						<th class="w-8">
							<input
								type="checkbox"
								class="checkbox checkbox-xs"
								checked={pageSelected}
								aria-label={m.bt_select_all()}
								title={m.bt_select_all()}
								onchange={togglePageSelection}
							/>
						</th>
						<th class="w-8 px-0!"><span class="sr-only">{m.actions()}</span></th>
						<th>{m.strategy()}</th>
						<th>{m.bt_col_range()} (UTC)</th>
						<th class="max-sm:hidden">{m.status()}</th>
						<th class="col-equity">{m.bt_equity()}</th>
						{@render sortHead('profit', m.profit_rate(), 'max-sm:hidden')}
						<th class="num">{m.max_drawdown_short()}</th>
						{@render sortHead('steady', m.steady_score(), '', m.steady_score_hint())}
						{@render sortHead('sharpe', m.sharpe_ratio())}
						<th class="num">{m.win_rate()}</th>
						<th class="num">{m.order_num()}</th>
						<th>{m.create_time()}</th>
						<th class="col-note">{m.bt_note()}</th>
					</tr>
				</thead>
				<tbody>
					{#each groups as group (group.batchId ?? group.tasks[0].id)}
						{#if group.batchId}
							{@const batchId = group.batchId}
							{@const open = expandedBatches.includes(batchId)}
							{@const size = group.tasks[0].batchSize ?? group.tasks.length}
							<tr class="batch-row">
								<td colspan={columnCount}>
									<div class="flex flex-wrap items-center gap-x-3 gap-y-1">
										<button
											class="btn btn-ghost btn-xs"
											aria-expanded={open}
											onclick={() => toggleBatch(batchId)}
										>
											<Icon name={open ? 'chevron-down' : 'chevron-right'} class="size-3.5" />
											<span class="font-medium"
												>{m.bt_batch({ id: batchId.slice(0, 8), count: size })}</span
											>
										</button>
										{#if size >= 2}
											<a
												class="btn btn-ghost btn-xs"
												href={localizeHref(
													`/backtest/compare?batch=${encodeURIComponent(batchId)}`
												)}
											>
												<Icon name="compare" class="size-3.5" />{m.bt_compare_batch()}
											</a>
										{/if}
									</div>
								</td>
							</tr>
							{#if open}
								{#each group.tasks as task (task.id)}
									{@render taskRow(task, true)}
								{/each}
							{/if}
						{:else}
							{@render taskRow(group.tasks[0], false)}
						{/if}
					{/each}
				</tbody>
			</table>
		{/if}
		{#if loaded && !loadError && (hasPrev || (hasNext && tasks.length > 0))}
			<div
				class="sticky left-0 flex items-center justify-end gap-2 border-t border-base-300 px-3 py-2"
			>
				<div class="join">
					<button
						class="btn btn-sm join-item"
						onclick={() => loadPage(false)}
						disabled={!hasPrev || loading}
					>
						<Icon name="double-left" class="size-3.5" />{m.bt_latest_page()}
					</button>
					<button
						class="btn btn-sm join-item"
						onclick={() => loadPage(true)}
						disabled={!hasNext || loading || !tasks.length}
					>
						{m.next_page()}<Icon name="chevron-right" class="size-3.5" />
					</button>
				</div>
			</div>
		{/if}
	</Panel>
</div>

<style>
	td.nested-cell {
		padding-left: 1.5rem;
	}
	/* 次要列在放不下的宽度隐藏：备注在展开行里可见可改，净值曲线在详情页 */
	@media (min-width: 640px) and (max-width: 1279px) {
		.col-note {
			display: none;
		}
	}
	@media (min-width: 640px) and (max-width: 1099px) {
		.col-equity {
			display: none;
		}
	}
	.is-selected > td {
		background: var(--bb-selected);
	}
	.is-loading {
		opacity: 0.6;
		transition: opacity 150ms var(--bb-ease);
	}
	.batch-row > td {
		background: var(--color-base-200);
		padding-block: 0.125rem;
	}
	.detail-row > td,
	.detail-row:hover > td {
		background: var(--color-base-200);
		cursor: default;
	}
	.note-cell {
		display: block;
		max-width: 100%;
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
		text-align: left;
		cursor: pointer;
		border-radius: 0.25rem;
	}
	.note-cell:hover {
		color: var(--bb-link);
	}
	.fact-grid {
		display: grid;
		grid-template-columns: repeat(auto-fill, minmax(9rem, 1fr));
		gap: 0.5rem 1.5rem;
		font-size: 0.8125rem;
		font-variant-numeric: tabular-nums;
	}
	.fact-grid dt {
		font-size: 0.75rem;
		color: var(--bb-subtle);
	}
	.fact-grid dd {
		overflow-wrap: anywhere;
	}
</style>
