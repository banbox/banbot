<script lang="ts">
	import { displayTimezone } from '$lib/stores/timezone';
	import { formatLogTimes } from '$lib/dateutil';
	import { onMount, tick } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import { EmptyState } from '$lib/ui';
	import { fmtNum } from '$lib/format';
	import { getAccApi } from '$lib/netio';
	import * as m from '$lib/paraglide/messages';
	import { alerts } from '$lib/stores/alerts';
	import { acc } from '$lib/dash/store';
	import { watchDashboard } from '$lib/dash/events';
	import { mergeLogTail } from '$lib/dash/log-tail';
	import { filterLogs, logTopic } from '$lib/dash/log-topic';
	import { page } from '$app/state';
	import { goto } from '$app/navigation';
	import { localizeHref } from '$lib/paraglide/runtime';
	import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import { diagnosticFailure, readDiagnostics } from '$lib/dash/diagnostics';
	import { filterDiagnosticLogs } from '$lib/dash/diagnostic-evidence';

	let logs = $state('');
	let logStart = $state(-1);
	// Cursor of the page that precedes the loaded text (the response's next_cursor).
	let logCursor = '';
	let loadingLogs = $state(false);
	let logStatus = $state<'loading' | 'ready' | 'disabled' | ReturnType<typeof diagnosticFailure>>(
		'loading'
	);
	let keepHistory = false;
	let request = 0;
	let dashboardAccount: typeof $acc | undefined;
	const topic = $derived(
		typeof window !== 'undefined' ? logTopic(page.url.searchParams.get('topic')) : ''
	);
	const linked = $derived(
		readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams())
	);
	const scoped = $derived(
		Boolean(linked.pair || linked.order_id || linked.start_ms || linked.end_ms)
	);
	const visibleLogs = $derived(filterDiagnosticLogs(filterLogs(logs, topic), linked));
	const topics = {
		process: m.live_process,
		market: m.live_market_freshness,
		connection: m.live_execution_connection,
		reconciliation: m.live_reconciliation
	};

	// 以下均为展示层状态：级别与关键字只过滤已载入的文本，不改变请求
	const levels = ['DEBUG', 'INFO', 'WARN', 'ERROR'] as const;
	type Level = (typeof levels)[number];
	const levelRank: Record<Level, number> = { DEBUG: 0, INFO: 1, WARN: 2, ERROR: 3 };
	const levelPattern =
		/^\d{4}\/\d{2}\/\d{2} \d{2}:\d{2}:\d{2}\.\d{3}(?: [+-]\d{2}:\d{2})?\s+\[?(DEBUG|INFO|WARN|WARNING|ERROR|DPANIC|PANIC|FATAL)\b/;
	const columnPattern =
		/^(\d{4}\/\d{2}\/\d{2} \d{2}:\d{2}:\d{2}\.\d{3})(?: [+-]\d{2}:\d{2})?[ \t]+(\[?[A-Z]+\]?)[ \t]+(.*)$/;
	let minLevel = $state<Level | ''>('');
	let keyword = $state('');
	let follow = $state(true);
	let paused = $state(false);
	let viewport = $state<HTMLDivElement>();

	const lines = $derived.by(() => {
		if (!visibleLogs) return [];
		// 没有时间戳前缀的行（堆栈、多行消息）沿用上一行的级别
		let current: Level | '' = '';
		return formatLogTimes(visibleLogs, $displayTimezone)
			.split('\n')
			.map((raw) => {
				const found = levelPattern.exec(raw)?.[1];
				if (found)
					current =
						found === 'WARNING'
							? 'WARN'
							: found === 'DPANIC' || found === 'PANIC' || found === 'FATAL'
								? 'ERROR'
								: (found as Level);
				// 带时间前缀的行拆成 时间 / 级别 / 消息 三列对齐；时间已换算到显示时区，写成 YYYY-MM-DD HH:mm:ss.SSS
				const cols = found ? columnPattern.exec(raw) : null;
				if (!cols) return { text: raw, level: current, cols: undefined };
				const time = cols[1].replaceAll('/', '-');
				return {
					text: `${time}\t${cols[2]}\t${cols[3]}`,
					level: current,
					cols: { time, level: cols[2], message: cols[3] }
				};
			});
	});
	const shownLines = $derived.by(() => {
		const needle = keyword.trim().toLowerCase();
		if (!minLevel && !needle) return lines;
		const floor = minLevel ? levelRank[minLevel] : -1;
		return lines.filter(
			(line) =>
				(floor < 0 || (line.level !== '' && levelRank[line.level] >= floor)) &&
				(!needle || line.text.toLowerCase().includes(needle))
		);
	});

	$effect(() => {
		void shownLines;
		if (!follow || !viewport) return;
		void tick().then(() => {
			if (viewport) viewport.scrollTop = viewport.scrollHeight;
		});
	});

	const filterActive = $derived(Boolean(minLevel || keyword.trim()));

	function clearFilters() {
		minLevel = '';
		keyword = '';
		if (topic) selectTopic('');
	}

	function onScroll() {
		if (!viewport) return;
		follow = viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight < 24;
	}

	async function loadOlder() {
		const fromBottom = viewport ? viewport.scrollHeight - viewport.scrollTop : 0;
		follow = false;
		await loadLogs('older');
		await tick();
		if (viewport) viewport.scrollTop = viewport.scrollHeight - fromBottom;
	}

	function selectTopic(value: string) {
		const url = new URL(page.url.href);
		if (value) url.searchParams.set('topic', value);
		else url.searchParams.delete('topic');
		void goto(url);
	}

	async function loadLogs(mode: 'manual' | 'older' | 'live', isCurrent = () => true) {
		if (loadingLogs) return;
		if (mode === 'older' && logStart === 0) {
			alerts.info(m.no_more_logs());
			return;
		}
		const account = $acc;
		const started = ++request;
		loadingLogs = mode !== 'live';
		const rsp = await getAccApi('/log', {
			cursor: mode === 'older' ? logCursor || undefined : undefined,
			limit: 20480
		}).finally(() => {
			if (started === request) loadingLogs = false;
		});
		if (!isCurrent() || started !== request || account !== $acc) return;
		if (rsp.code != 200) {
			logStatus = rsp.msg === 'no log file' ? 'disabled' : diagnosticFailure(rsp.code, rsp.msg);
			return;
		}
		logStatus = 'ready';
		const slice = { start: rsp.start, text: rsp.data as string };
		const result =
			mode === 'live' && keepHistory
				? mergeLogTail({ start: logStart, text: logs }, slice)
				: mode === 'older'
					? { start: slice.start, text: slice.text + logs }
					: slice;
		keepHistory = result !== slice;
		logs = result.text;
		logStart = result.start;
		if (result === slice || mode === 'older')
			logCursor = (rsp.next_cursor as string | undefined) ?? '';
	}

	onMount(() => {
		const stop = watchDashboard(['logs'], async (_, isCurrent) => {
			if (dashboardAccount !== $acc) {
				dashboardAccount = $acc;
				request++;
				loadingLogs = false;
				logs = '';
				logStatus = 'loading';
				logStart = -1;
				logCursor = '';
				keepHistory = false;
				paused = false;
			}
			if (paused) return;
			await loadLogs('live', isCurrent);
		});
		return () => {
			request++;
			stop();
		};
	});

	// Whitespace literals kept in script so the template does not need string-literal mustaches.
	const TAB = '\t';
	const NL = '\n';
</script>

<div class="flex h-[calc(100dvh-var(--bb-topbar-h))] min-h-0 flex-col">
	<div
		class="flex min-h-10 shrink-0 flex-wrap items-center gap-x-3 gap-y-1.5 border-b border-base-300 px-3 py-1"
	>
		<h1 class="text-sm font-semibold">{m.system_logs()}</h1>
		<label class="flex items-center gap-1.5 text-xs">
			<span class="bb-muted">{m.wp15_log_topic()}</span>
			<select
				class="select select-xs w-auto max-sm:select-sm"
				value={topic}
				onchange={(event) => selectTopic(event.currentTarget.value)}
			>
				<option value="">{m.all()}</option>
				{#each Object.entries(topics) as [value, label] (value)}
					<option {value}>{label()}</option>
				{/each}
			</select>
		</label>
		<label class="flex items-center gap-1.5 text-xs">
			<span class="bb-muted">{m.dash_log_level()}</span>
			<select class="select select-xs w-auto max-sm:select-sm" bind:value={minLevel}>
				<option value="">{m.all()}</option>
				{#each levels as level (level)}
					<option value={level}>{level === 'ERROR' ? level : `${level}+`}</option>
				{/each}
			</select>
		</label>
		<label class="input input-xs w-44 max-sm:input-sm">
			<Icon name="search" class="size-3.5 shrink-0 bb-subtle" />
			<input
				type="search"
				bind:value={keyword}
				placeholder={m.dash_log_search()}
				aria-label={m.dash_log_search()}
			/>
		</label>
		{#if $acc.token}<div class="min-w-0"><DiagnosticLinks current="log" /></div>{/if}
		{#if topic === 'connection' || topic === 'reconciliation'}
			<a class="link link-primary text-xs" href={localizeHref('/dash/exec')}>{m.exec_title()}</a>
		{/if}
		<div class="ml-auto flex flex-wrap items-center gap-x-3 gap-y-1.5">
			{#if logStatus === 'ready'}
				<span class="text-xs tabular-nums bb-subtle" role="status"
					>{m.dash_log_lines({
						count: filterActive
							? `${fmtNum(shownLines.length, { digits: 0 })} / ${fmtNum(lines.length, { digits: 0 })}`
							: fmtNum(shownLines.length, { digits: 0 })
					})}</span
				>
				<span class="text-xs bb-subtle" title={m.timezone()}>{$displayTimezone}</span>
			{/if}
			<label class="flex cursor-pointer items-center gap-1.5 text-xs">
				<input
					type="checkbox"
					class="checkbox checkbox-xs"
					bind:checked={follow}
				/>{m.dash_log_follow()}
			</label>
			<button
				type="button"
				class="btn btn-xs max-sm:btn-sm"
				aria-pressed={paused}
				title={paused ? m.dash_log_paused() : undefined}
				onclick={() => (paused = !paused)}
			>
				{#if paused}<Icon name="play" class="size-3.5" />{/if}{paused
					? m.dash_log_resume()
					: m.dash_log_pause()}
			</button>
			<button
				type="button"
				class="btn btn-xs max-sm:btn-sm"
				onclick={() => loadLogs('manual')}
				disabled={loadingLogs}
			>
				{#if loadingLogs}<span class="loading loading-spinner loading-xs" aria-hidden="true"
					></span>{:else}<Icon name="refresh" class="size-3.5" />{/if}
				{m.refresh()}
			</button>
		</div>
	</div>

	{#if scoped || paused}
		<div
			class="flex shrink-0 flex-wrap items-center gap-x-4 gap-y-1 border-b border-base-300 bg-base-200 px-3 py-1.5"
		>
			{#if scoped}<span
					class="badge badge-soft badge-info badge-sm h-auto"
					title={m.diag_log_scope()}>{m.diag_log_scope()}</span
				>{/if}
			{#if paused}<span class="badge badge-soft badge-warning badge-sm ml-auto"
					>{m.dash_log_paused()}</span
				>{/if}
		</div>
	{/if}

	<div
		class="min-h-0 flex-1 overflow-auto bg-base-100 focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-primary"
		bind:this={viewport}
		onscroll={onScroll}
		tabindex="0"
		role="region"
		aria-label={m.system_logs()}
	>
		{#if logStart > 0}
			<div class="border-b border-base-300 px-3 py-1.5">
				<button
					type="button"
					class="btn btn-ghost btn-xs"
					onclick={loadOlder}
					disabled={loadingLogs}
				>
					{loadingLogs ? m.loading() : m.dash_log_load_older()}
				</button>
			</div>
		{/if}
		{#if logStatus === 'loading'}
			<p class="flex min-h-24 items-center gap-2 p-3 text-[0.8125rem] bb-muted" role="status">
				<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
			</p>
		{:else if logStatus !== 'ready'}
			<div class="p-3"><DiagnosticError state={logStatus} /></div>
		{:else if !shownLines.length}
			{#if topic || scoped || minLevel || keyword.trim()}
				<EmptyState icon="filter" title={m.wp15_log_no_matches()}>
					<button type="button" class="btn btn-sm" onclick={clearFilters}
						>{m.audit_clear_filters()}</button
					>
				</EmptyState>
			{:else}
				<EmptyState icon="terminal" title={m.no_data()} description={m.dash_log_empty_desc()} />
			{/if}
		{:else}
			<pre
				class="bb-log px-3 py-2 font-mono text-xs leading-[1.45]"
				style="--bb-log-max-h: none">{#each shownLines as line, i (i)}<span
						class="bb-log-line"
						class:text-error={line.level === 'ERROR'}
						class:text-warning={line.level === 'WARN'}
						class:is-cols={line.cols}
						class:bb-muted={line.level === 'DEBUG'}
						>{#if line.cols}<span class="bb-log-cell">{line.cols.time}{TAB}</span><span
								class="bb-log-cell">{line.cols.level}{TAB}</span
							><span class="bb-log-msg">{line.cols.message}{NL}</span
							>{:else}{line.text}{NL}{/if}</span
					>{/each}</pre>
		{/if}
	</div>
</div>

<style>
	.bb-log {
		white-space: pre-wrap;
		overflow-wrap: anywhere;
		tab-size: 4;
	}
	.bb-log-line {
		display: block;
		min-height: 1.45em;
	}
	/* 列之间的制表符保留在文本里（整行复制仍是制表符分隔），对齐交给栅格，制表符自身不占宽度 */
	.bb-log-cell {
		tab-size: 1;
	}
	.bb-log-msg {
		tab-size: 2;
	}
	@media (min-width: 640px) {
		.bb-log-line.is-cols {
			display: grid;
			grid-template-columns: 23ch 8ch minmax(0, 1fr);
			column-gap: 1.5ch;
		}
		.bb-log-cell {
			white-space: pre;
			tab-size: 0;
		}
	}
</style>
