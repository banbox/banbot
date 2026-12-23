<script lang="ts">
	// Script management. Research (live=false) can turn scripts on, roll back and turn off after
	// a confirmation preview. Live (live=true) is read-only: it shows scripts, versions, diffs
	// and the pending approvals of scripts that can trade.
	import { onMount, untrack } from 'svelte';
	import CodeMirror from '$lib/dev/CodeMirror.svelte';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState, Skeleton, Tip } from '$lib/ui';
	import ResultView from '$lib/agent/ResultView.svelte';
	import { parseScriptOutput, scriptNotes } from '$lib/agent/result';
	import { askAssistant } from '$lib/agent/ask';
	import { localizeHref, getLocale } from '$lib/paraglide/runtime';
	import { fmtDateStr } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { approvalList } from '$lib/dash/approvals';
	import { loadAllPages } from '$lib/dash/paging';
	import * as m from '$lib/paraglide/messages.js';
	import { diffLines, changedLines, collapseDiff } from './diff';
	import {
		EXAMPLE_PROMPTS,
		capTags,
		canTrade,
		scriptState,
		hasNewerVersion,
		sortVersions,
		latestRuns,
		runBrief,
		relativeTime,
		explainDecision,
		errorView,
		failureKey,
		pendingFor,
		slotKey,
		rollbackNote,
		type ScriptApproval,
		type ErrorKind
	} from './present';
	import {
		scriptApi,
		type ConfirmDecision,
		type HistoryVersion,
		type RunOutput,
		type RunRecord,
		type ScriptAction,
		type ScriptErr,
		type ScriptRow,
		type ScriptVersion
	} from './api';

	let { live }: { live: boolean } = $props();
	const api = $derived(scriptApi(live));

	type Tab = 'source' | 'versions' | 'diff' | 'run' | 'log';
	let rows = $state<ScriptRow[]>([]);
	let loading = $state(true);
	let failure = $state<{ code: number; msg: string }>();
	let filter = $state('');
	let current = $state<string>();
	let versions = $state<HistoryVersion[]>([]);
	let shown = $state<ScriptVersion>();
	let tab = $state<Tab>('source');
	let editor = $state<CodeMirror>();
	let draft = $state('');
	let diffA = $state(0);
	let diffB = $state(0);
	let diffSources = $state<[string, string]>(['', '']);
	let diffFull = $state(false);
	let params = $state('{}');
	const paramsInvalid = $derived.by(() => {
		if (!params.trim()) return false;
		try {
			JSON.parse(params);
			return false;
		} catch {
			return true;
		}
	});
	let running = $state(false);
	let runOut = $state<RunOutput>();
	let runErr = $state<ScriptErr>();
	let previewing = $state(false);
	let applying = $state(false);
	let confirming = $state<{ action: ScriptAction; version: number; decision: ConfirmDecision }>();
	let acked = $state(false);
	let notice = $state<{ text: string; error: boolean }>();
	let runs = $state<RunRecord[]>([]);
	let runsState = $state<'unknown' | 'ok' | 'unavailable' | 'error'>('unknown');
	let approvals = $state<ScriptApproval[]>([]);
	let copied = $state(-1);
	let now = $state(Date.now());

	const selected = $derived(rows.find((r) => r.name === current));
	const edited = $derived(!!shown && draft !== (shown.source ?? ''));
	const diff = $derived(diffLines(diffSources[0], diffSources[1]));
	const diffView = $derived(diffFull ? diff : collapseDiff(diff, 3));
	const pendingCount = $derived(
		$approvalList?.data?.enabled ? $approvalList.data.pending_count : 0
	);
	const scriptPending = $derived(live && selected ? pendingFor(approvals, selected.name) : []);
	const visibleRows = $derived(
		rows.filter((r) => !filter.trim() || r.name.toLowerCase().includes(filter.trim().toLowerCase()))
	);
	const explained = $derived(confirming ? explainDecision(confirming.decision) : undefined);
	const relative = $derived(new Intl.RelativeTimeFormat(getLocale(), { numeric: 'auto' }));
	const when = (ms?: number) => (ms ? fmtDateStr(ms, 'YYYY-MM-DD HH:mm', $displayTimezone) : '');
	const ago = (ms?: number) => {
		if (!ms) return '';
		const r = relativeTime(ms, now);
		return relative.format(r.value, r.unit);
	};

	const slotLabels: Record<string, () => string> = {
		research: m.sm_slot_research,
		ui: m.sm_slot_ui,
		filter: m.sm_slot_filter,
		signal: m.sm_slot_signal,
		strategy: m.sm_slot_strategy,
		entry_filter: m.sm_slot_entry_filter,
		portfolio: m.sm_slot_portfolio,
		other: m.sm_slot_other
	};
	const slotName = (slot?: string) => slotLabels[slotKey(slot)]();
	const stateLabels = {
		active: m.sm_state_active,
		inactive: m.sm_state_inactive,
		error: m.sm_state_error,
		rolled_back: m.sm_state_rolled_back
	};
	const stateDot = {
		active: 'bg-success',
		inactive: 'bg-base-content/30',
		error: 'bg-error',
		rolled_back: 'bg-warning'
	};
	const tagLabels: Record<string, () => string> = {
		trade: m.sm_tag_trade,
		net: m.sm_tag_net,
		notify: m.sm_tag_notify,
		'data.read': m.sm_tag_data_read,
		query: m.sm_tag_query,
		ui: m.sm_tag_ui,
		kv: m.sm_tag_kv
	};
	const tagName = (cap: string) => tagLabels[cap]?.() ?? cap;
	const errLabels: Record<ErrorKind, () => string> = {
		syntax: m.sm_err_syntax,
		meta: m.sm_err_meta,
		capability: m.sm_err_capability,
		timeout: m.sm_err_timeout,
		runtime: m.sm_err_runtime,
		output: m.sm_err_output,
		data_missing: m.sm_err_data_missing,
		limit: m.sm_err_limit,
		params: m.sm_err_params,
		request: m.sm_err_request
	};
	const failLabels = {
		denied: m.sm_fail_denied,
		missing: m.sm_fail_missing,
		unavailable: m.sm_fail_unavailable,
		conflict: m.sm_fail_conflict,
		busy: m.sm_fail_busy,
		bad_request: m.sm_fail_bad_request,
		generic: m.sm_fail_generic
	};
	const reasonLabels: Record<string, () => string> = {
		strategy: m.sm_reason_strategy,
		trade: m.sm_reason_trade,
		filter: m.sm_reason_filter,
		replace: m.sm_reason_replace,
		net: m.sm_reason_net,
		preauth_covered: m.sm_reason_preauth_covered,
		paper_trade: m.sm_reason_paper_trade,
		unknown_op: m.sm_reason_unknown_op
	};
	const hintLabels: Record<string, () => string> = {
		hash: m.sm_hint_hash,
		caps: m.sm_hint_caps,
		trigger: m.sm_hint_trigger,
		symbols: m.sm_hint_symbols,
		audit: m.sm_hint_audit,
		preauth: m.sm_hint_preauth,
		account: m.sm_hint_account,
		limits: m.sm_hint_limits,
		rule_id: m.sm_hint_rule_id,
		diff: m.sm_hint_diff
	};
	const exampleLabels: Record<(typeof EXAMPLE_PROMPTS)[number], () => string> = {
		rsi_alert: m.sm_ex_rsi_alert,
		top_volume: m.sm_ex_top_volume,
		weekly_filter: m.sm_ex_weekly_filter
	};
	const actionTitle = (action: ScriptAction, version: number) =>
		action === 'activate'
			? m.sm_confirm_activate({ version })
			: action === 'rollback'
				? m.sm_confirm_rollback({ version })
				: m.sm_confirm_disable();
	const doneText = (action: ScriptAction, version: number) =>
		action === 'activate'
			? m.sm_confirm_done_activate({ version })
			: action === 'rollback'
				? m.sm_confirm_done_rollback({ version })
				: m.sm_confirm_done_disable();
	const tabs: [Tab, () => string][] = [
		['source', m.sc_tab_source],
		['versions', m.sc_tab_versions],
		['diff', m.sc_tab_diff],
		['run', m.sc_tab_run],
		['log', m.sm_tab_log]
	];
	const failText = (code: number, msg?: string) =>
		failLabels[failureKey(code)]() + (msg && failureKey(code) === 'generic' ? ` (${msg})` : '');

	async function load(keep = false) {
		loading = !keep;
		failure = undefined;
		const rsp = await api.list();
		loading = false;
		if (rsp.code !== 200) {
			failure = { code: rsp.code, msg: rsp.msg || '' };
			return;
		}
		rows = (rsp.data ?? []) as ScriptRow[];
		now = Date.now();
		void loadRuns();
		void loadApprovals();
		if (!current || !rows.some((r) => r.name === current)) await select(rows[0]?.name);
		else await reloadVersions();
	}

	// A refresh picks up versions saved elsewhere (assistant, MCP). The view follows the newest version
	// only when the newest was shown and not edited.
	async function reloadVersions() {
		const name = current;
		if (!name) return;
		const rsp = await api.history(name);
		if (current !== name || rsp.code !== 200) return;
		const previous = versions.at(-1)?.version;
		versions = sortVersions((rsp.data ?? []) as HistoryVersion[]);
		const last = versions.at(-1)?.version;
		if (!last || last === previous) return;
		diffB = last;
		diffA = versions.at(-2)?.version ?? last;
		if (!edited && (!shown || shown.version === previous)) await show(last);
	}

	async function loadRuns() {
		if (runsState === 'unavailable') return;
		const rsp = await api.runs(undefined, 200);
		if (rsp.code === 404) {
			runsState = 'unavailable';
			return;
		}
		if (rsp.code !== 200 || !Array.isArray(rsp.data)) {
			// A failed refresh keeps what is already shown; only a first load reports the error.
			if (runsState !== 'ok') runsState = 'error';
			return;
		}
		runsState = 'ok';
		runs = rsp.data as RunRecord[];
		const last = latestRuns(runs);
		rows = rows.map((r) => ({ ...r, last_run: last.get(r.name) ?? r.last_run ?? null }));
	}

	async function loadApprovals() {
		if (!live) return;
		const rsp = await loadAllPages((cursor) => api.approvals(cursor));
		approvals = rsp.code === 200 && Array.isArray(rsp.items) ? (rsp.items as ScriptApproval[]) : [];
	}

	async function select(name?: string) {
		current = name;
		versions = [];
		shown = undefined;
		runOut = runErr = undefined;
		confirming = undefined;
		diffFull = false;
		if (!name) return;
		const rsp = await api.history(name);
		// The user may have picked another script while this one was loading.
		if (current !== name) return;
		if (rsp.code !== 200) {
			failure = { code: rsp.code, msg: rsp.msg || '' };
			return;
		}
		versions = sortVersions((rsp.data ?? []) as HistoryVersion[]);
		const last = versions.at(-1);
		diffB = last?.version ?? 0;
		diffA = versions.at(-2)?.version ?? diffB;
		if (last) await show(last.version);
	}

	let showSeq = 0;
	async function show(version: number) {
		if (!current) return;
		const name = current,
			seq = ++showSeq;
		const rsp = await api.get(name, version);
		if (seq !== showSeq || current !== name) return;
		if (rsp.code !== 200) {
			notice = { text: failText(rsp.code, rsp.msg), error: true };
			return;
		}
		if (shown?.version !== version) runOut = runErr = undefined;
		shown = rsp.data as ScriptVersion;
		draft = shown.source ?? '';
	}

	async function compare() {
		if (!current) return;
		const name = current,
			va = diffA,
			vb = diffB;
		const [a, b] = await Promise.all([api.get(name, va), api.get(name, vb)]);
		if (current !== name || diffA !== va || diffB !== vb) return;
		diffSources = [
			(a.data as ScriptVersion)?.source ?? '',
			(b.data as ScriptVersion)?.source ?? ''
		];
	}

	$effect(() => {
		if (tab === 'diff' && diffA && diffB) void compare();
	});
	$effect(() => {
		// Only reload the editor when the tab/version changes, never on keystrokes.
		if (tab === 'source' && editor && shown) {
			const view = shown,
				name = current;
			untrack(() => editor?.setValue(`${name}.js`, draft || view.source || ''));
		}
	});
	$effect(() => {
		if (tab === 'log' && current && runsState !== 'unavailable') void loadRuns();
	});

	async function trial() {
		if (!shown || running) return;
		let parsed: unknown = {};
		try {
			parsed = JSON.parse(params.trim() || '{}');
		} catch {
			runErr = { kind: 'params', message: m.sc_params_invalid() };
			return;
		}
		running = true;
		runOut = runErr = undefined;
		// An edited draft is run as source; an untouched version by reference so its hash is exact.
		const body = edited
			? { name: shown.name, source: draft, slot: shown.slot, params: parsed }
			: { name: shown.name, version: shown.version, params: parsed };
		const rsp = await api.run(body);
		running = false;
		if (rsp.code !== 200) runErr = { kind: 'request', message: failText(rsp.code, rsp.msg) };
		else if (rsp.error) runErr = rsp.error as ScriptErr;
		else runOut = (rsp.data ?? {}) as RunOutput;
		void loadRuns();
	}

	async function ask(action: ScriptAction, version: number) {
		if (!current || live || previewing) return;
		notice = undefined;
		acked = false;
		confirming = undefined;
		previewing = true;
		const name = current;
		const rsp = await api.preview(action, name, version);
		previewing = false;
		// A preview must never open a confirmation under another script: apply() acts on the current one.
		if (current !== name) return;
		if (rsp.code !== 200) {
			notice = { text: failText(rsp.code, rsp.msg), error: true };
			return;
		}
		confirming = {
			action,
			version,
			decision: (rsp.data ?? { required: false }) as ConfirmDecision
		};
	}

	async function apply() {
		if (!confirming || !current || applying) return;
		const { action, version, decision } = confirming;
		if (decision.blocked || (decision.required && !acked)) return;
		applying = true;
		const rsp = await api.apply(action, current, version, decision.required);
		applying = false;
		if (rsp.code !== 200) {
			notice = { text: failText(rsp.code, rsp.msg), error: true };
			return;
		}
		confirming = undefined;
		notice = { text: doneText(action, version), error: false };
		const name = current;
		await load(true);
		if (!name) return;
		await select(name);
		// keep showing the version that was just turned on, not the newest one
		if (action !== 'disable') await show(version);
	}

	async function copy(i: number, text: string) {
		try {
			await navigator.clipboard.writeText(text);
			copied = i;
			setTimeout(() => (copied = -1), 1800);
		} catch {
			// The sentence stays selectable when the clipboard is unavailable.
		}
	}

	const rollbackText = (row: ScriptRow) => {
		const note = rollbackNote(row);
		if (!note) return '';
		const at = note.atMs ? when(note.atMs) : '-';
		if (note.kind === 'to')
			return note.from
				? m.sm_rb_to({ from: note.from, to: note.to ?? 0, when: at })
				: m.sm_rb_to_nofrom({ to: note.to ?? 0, when: at });
		return note.from
			? m.sm_rb_off({ from: note.from, when: at })
			: m.sm_rb_off_nofrom({ when: at });
	};
	const askFix = (err: ScriptErr) =>
		askAssistant(
			m.sm_run_fix_prompt({
				name: current ?? '',
				error: [err.kind, err.message].filter(Boolean).join(': ')
			})
		);
	const safetyHref = localizeHref('/dash/ai/safety');

	onMount(() => {
		void load();
		const timer = setInterval(() => (now = Date.now()), 30_000);
		return () => clearInterval(timer);
	});
</script>

<div class="bb-page">
	<PageHeader title={m.sc_title()} description={live ? m.sm_live_readonly_hint() : m.sc_desc()}>
		{#snippet actions()}
			{#if live}
				<a class="btn btn-sm" href={safetyHref}>{m.palette_ai_safety()}</a>
				<a class="btn btn-sm" href={localizeHref('/dash/approvals')}>
					<Icon name="clipboard-check" class="size-4" />{m.sc_approvals_link()}
					{#if pendingCount}<span class="badge badge-warning badge-sm tabular-nums"
							>{pendingCount}</span
						>{/if}
				</a>
			{/if}
			<button type="button" class="btn btn-sm" disabled={loading} onclick={() => load()}>
				<Icon name="refresh" class="size-4" />{m.refresh()}
			</button>
		{/snippet}
	</PageHeader>

	{#if failure}
		<EmptyState
			tone="error"
			title={m.sc_load_failed({ reason: failText(failure.code, failure.msg) })}
			description={m.sc_endpoint_hint()}
		>
			<button type="button" class="btn btn-sm" onclick={() => load()}>{m.sm_retry()}</button>
		</EmptyState>
	{:else if loading}
		<div class="bb-master-detail" role="status" aria-label={m.loading()}>
			<Panel><Skeleton variant="rows" rows={5} /></Panel>
			<Panel><Skeleton variant="lines" lines={6} /></Panel>
		</div>
	{:else if !rows.length}
		<Panel>
			<EmptyState
				title={m.sm_empty_title()}
				description={live ? m.sm_empty_desc_live() : m.sm_empty_desc()}
				icon="code"
			>
				{#if !live}
					<ul
						class="w-full max-w-xl divide-y divide-base-300 rounded-md border border-base-300 text-left"
					>
						{#each EXAMPLE_PROMPTS as key, i (key)}
							<li
								class="flex flex-wrap items-center justify-end gap-2 px-3 py-2 text-[0.8125rem] text-base-content"
							>
								<span class="min-w-0 flex-1 basis-48 wrap-anywhere">{exampleLabels[key]()}</span>
								<button
									type="button"
									class="btn btn-ghost btn-xs"
									onclick={() => copy(i, exampleLabels[key]())}
								>
									<Icon name="doc-copy" class="size-3.5" />{copied === i
										? m.sm_copied()
										: m.sm_copy_example()}
								</button>
								<button
									type="button"
									class="btn btn-xs"
									onclick={() => askAssistant(exampleLabels[key]())}>{m.sm_ask_example()}</button
								>
							</li>
						{/each}
					</ul>
				{/if}
			</EmptyState>
		</Panel>
	{:else}
		<div class="bb-master-detail min-h-0">
			<Panel title={m.sc_list()} count={rows.length} flush>
				{#if rows.length > 6}
					<div class="border-b border-base-300 p-2">
						<input
							type="search"
							class="input input-sm w-full"
							placeholder={m.sm_filter_ph()}
							aria-label={m.sm_filter_ph()}
							bind:value={filter}
						/>
					</div>
				{/if}
				{#if !visibleRows.length}
					<p class="bb-muted p-3 text-sm">{m.sm_list_none()}</p>
				{/if}
				<ul class="divide-y divide-base-300" aria-label={m.sc_list()}>
					{#each visibleRows as row (row.name)}
						{@const state = scriptState(row)}
						{@const tags = capTags(row.capabilities)}
						{@const waiting = live ? pendingFor(approvals, row.name).length : 0}
						<li>
							<button
								type="button"
								class="script-row flex w-full flex-col gap-1 px-3 py-2.5 text-left"
								class:is-current={row.name === current}
								aria-current={row.name === current ? 'true' : undefined}
								onclick={() => select(row.name)}
							>
								<span class="flex items-center gap-2">
									<span class="size-2 shrink-0 rounded-full {stateDot[state]}" aria-hidden="true"
									></span>
									<code class="min-w-0 flex-1 truncate text-sm font-medium">{row.name}</code>
									<span
										class="shrink-0 text-xs {state === 'error'
											? 'text-error'
											: state === 'rolled_back'
												? 'text-warning'
												: 'bb-muted'}">{stateLabels[state]()}</span
									>
								</span>
								<span class="bb-muted flex items-center gap-1.5 text-xs">
									<span class="truncate">{slotName(row.slot)}</span><span aria-hidden="true">·</span
									>
									<span class="tabular-nums">v{row.active?.version ?? row.version}</span>
									{#if hasNewerVersion(row)}<span class="truncate bb-subtle"
											>{m.sm_newer_version({ version: row.version })}</span
										>{/if}
								</span>
								<span class="bb-subtle truncate text-xs">
									{#if row.last_run}
										{m.sm_last_run({ when: ago(row.last_run.time_ms) })} · {runBrief(
											row.last_run,
											48
										) || (row.last_run.ok ? m.sm_log_ok() : m.sm_log_failed())}
									{:else if runsState === 'ok'}{m.sm_never_run()}{:else}{m.sm_updated({
											when: ago(row.created_ms)
										})}{/if}
								</span>
								{#if tags.length || waiting}
									<span class="flex flex-wrap gap-1">
										{#each tags as tag (tag.cap)}
											<span
												class="badge badge-sm {tag.warn
													? 'badge-warning badge-soft'
													: 'badge-ghost'}">{tagName(tag.cap)}</span
											>
										{/each}
										{#if waiting}<span class="badge badge-sm badge-warning"
												>{m.sm_pending_badge()}</span
											>{/if}
									</span>
								{/if}
							</button>
						</li>
					{/each}
				</ul>
			</Panel>

			{#if selected && shown}
				{@const state = scriptState(selected)}
				{@const tags = capTags(shown.capabilities ?? selected.capabilities)}
				<Panel title={selected.name}>
					{#snippet actions()}
						{#if !live}
							<button
								type="button"
								class="btn btn-sm btn-primary"
								disabled={previewing || selected.active?.version === shown?.version}
								title={selected.active?.version === shown?.version
									? m.sm_version_running()
									: undefined}
								onclick={() => ask('activate', shown!.version)}
							>
								{#if previewing}<span class="loading loading-spinner loading-xs"
									></span>{/if}{m.sc_activate()} v{shown!.version}
							</button>
							{#if selected.active && shown!.version < selected.active.version}
								<button
									type="button"
									class="btn btn-sm"
									disabled={previewing}
									onclick={() => ask('rollback', shown!.version)}>{m.sc_rollback()}</button
								>
							{/if}
							{#if selected.active}
								<button
									type="button"
									class="btn btn-sm btn-ghost"
									disabled={previewing}
									onclick={() => ask('disable', selected.active!.version)}>{m.sc_disable()}</button
								>
							{/if}
						{/if}
					{/snippet}

					<div class="bb-dl-cols mb-3">
						<dl class="bb-dl mb-3">
							<dt>{m.status()}</dt>
							<dd class="flex items-center gap-2">
								<span class="size-2 rounded-full {stateDot[state]}" aria-hidden="true"
								></span>{stateLabels[state]()}
								{#if selected.active}<span class="bb-muted"
										>v{selected.active.version} · {when(selected.active.activated_ms)}</span
									>{/if}
							</dd>
							<dt>{m.sm_field_slot()}</dt>
							<dd>{slotName(shown.slot)}</dd>
							<dt>{m.sm_field_last_run()}</dt>
							<dd>
								{#if selected.last_run}
									<span class={selected.last_run.ok ? '' : 'text-error'}
										>{selected.last_run.ok ? m.sm_log_ok() : m.sm_log_failed()}</span
									>
									· {ago(selected.last_run.time_ms)}{runBrief(selected.last_run, 100)
										? ` · ${runBrief(selected.last_run, 100)}`
										: ''}
								{:else}<span class="bb-muted">{m.sm_never_run()}</span>{/if}
							</dd>
						</dl>
						<dl class="bb-dl">
							{#if shown.meta?.doc}
								<dt>{m.sm_field_doc()}</dt>
								<dd class="wrap-anywhere">{shown.meta.doc}</dd>
							{/if}
							<dt>{m.sm_field_caps()}</dt>
							<dd>
								<span class="flex flex-wrap gap-1">
									{#each tags as tag (tag.cap)}
										<span
											class="badge badge-sm {tag.warn ? 'badge-warning badge-soft' : 'badge-ghost'}"
											>{tagName(tag.cap)}</span
										>
									{:else}<span class="bb-muted">-</span>{/each}
								</span>
								{#if canTrade(tags.map((t) => t.cap))}<span class="bb-muted mt-1 block text-xs"
										>{m.sm_trade_note()}</span
									>{/if}
							</dd>
						</dl>
					</div>

					{#if selected.auto_rolled_back}
						<p
							class="-mx-4 mb-3 flex flex-wrap items-center gap-x-3 gap-y-1 border-y border-warning bg-base-200/60 px-4 py-2 text-[0.8125rem]"
							role="status"
						>
							<Icon name="alert" class="size-4 shrink-0 text-warning" />
							<span class="min-w-0 flex-1 wrap-anywhere">{rollbackText(selected)}</span>
							{#if runsState !== 'unavailable'}
								<button type="button" class="btn btn-xs" onclick={() => (tab = 'log')}
									>{m.sm_rb_view()}</button
								>
							{/if}
						</p>
					{/if}

					{#if scriptPending.length}
						<div
							class="-mx-4 mb-3 flex flex-wrap items-center gap-x-3 gap-y-1 border-y border-warning bg-base-200/60 px-4 py-2 text-[0.8125rem]"
							role="status"
						>
							<Icon name="clipboard-check" class="size-4 shrink-0 text-warning" />
							<div class="min-w-0 flex-1">
								<p class="font-medium">{m.sm_pending_title()}</p>
								{#each scriptPending as item (item.id)}
									<p class="bb-muted">
										{m.sm_pending_line({
											kind:
												item.kind === 'rollback'
													? m.sm_pending_kind_rollback()
													: item.kind === 'disable'
														? m.sm_pending_kind_disable()
														: m.sm_pending_kind_activate(),
											version: item.version ?? '-',
											who: item.applicant ?? '-'
										})}
									</p>
								{/each}
							</div>
							<a class="btn btn-sm" href={safetyHref}>{m.sm_pending_open()}</a>
						</div>
					{/if}

					{#if previewing}
						<p role="status" class="bb-muted mb-3 flex items-center gap-2 text-sm">
							<span class="loading loading-spinner loading-xs"></span>{m.sm_confirm_busy()}
						</p>
					{/if}
					{#if confirming && explained}
						<section
							class="-mx-4 mb-3 space-y-2 border-y bg-base-200/60 px-4 py-3 text-sm {explained.state ===
							'blocked'
								? 'border-error'
								: 'border-warning'}"
							aria-label={m.sc_confirm_title()}
						>
							<h3 class="font-semibold">{actionTitle(confirming.action, confirming.version)}</h3>
							{#if explained.state === 'blocked'}
								<p class="font-medium text-error">{m.sm_blocked_title()}</p>
								<p class="wrap-anywhere">
									{explained.next === 'preauth' ? m.sm_blocked_live_trade() : explained.blockedRaw}
								</p>
							{:else}
								<p class="font-medium">
									{explained.state === 'confirm' ? m.sm_confirm_needs() : m.sm_confirm_free()}
								</p>
							{/if}
							{#if explained.reasons.length}
								<ul class="list-disc space-y-0.5 pl-5">
									{#each explained.reasons as r, _i (_i)}<li class="wrap-anywhere">
											{r.key ? reasonLabels[r.key]() : r.raw}
										</li>{/each}
								</ul>
							{/if}
							{#if explained.state === 'blocked' && explained.next === 'preauth'}
								<p class="bb-muted">{m.sm_blocked_next()}</p>
								<a class="btn btn-sm" href={safetyHref}>{m.sm_blocked_open_safety()}</a>
							{/if}
							{#if explained.hints.length && explained.state !== 'blocked'}
								<p class="bb-subtle text-xs">
									{m.sm_confirm_check()}{explained.hints
										.map((h) => (h.key ? hintLabels[h.key]() : h.raw))
										.join(m.sm_list_sep())}
								</p>
							{/if}
							{#if explained.state === 'confirm'}
								<label class="flex items-center gap-2"
									><input
										type="checkbox"
										class="checkbox checkbox-sm"
										bind:checked={acked}
									/>{m.sc_confirm_ack()}</label
								>
							{/if}
							<div class="flex flex-wrap items-center gap-2">
								<button
									type="button"
									class="btn btn-sm btn-primary"
									disabled={explained.state === 'blocked' ||
										(explained.state === 'confirm' && !acked) ||
										applying}
									title={explained.state === 'blocked' ? m.sm_blocked_title() : undefined}
									onclick={apply}
								>
									{#if applying}<span class="loading loading-spinner loading-xs"
										></span>{/if}{m.sc_confirm_do()}
								</button>
								<button
									type="button"
									class="btn btn-sm btn-ghost"
									disabled={applying}
									onclick={() => (confirming = undefined)}>{m.cancel()}</button
								>
								<span class="bb-subtle text-xs">{m.sm_undo_hint()}</span>
							</div>
						</section>
					{/if}
					{#if notice}
						<p
							role={notice.error ? 'alert' : 'status'}
							class="mb-3 text-sm wrap-anywhere {notice.error ? 'text-error' : ''}"
						>
							{notice.text}
						</p>
					{/if}

					<div
						role="tablist"
						tabindex="-1"
						class="tabs tabs-border mb-3 overflow-x-auto"
						onkeydown={(event) => {
							if (event.key !== 'ArrowRight' && event.key !== 'ArrowLeft') return;
							const ids = tabs.map(([id]) => id);
							const next =
								ids[
									(ids.indexOf(tab) + (event.key === 'ArrowRight' ? 1 : -1) + ids.length) %
										ids.length
								];
							event.preventDefault();
							tab = next;
							queueMicrotask(() => document.getElementById('sm-tab-' + next)?.focus());
						}}
					>
						{#each tabs as [id, label] (id)}
							<button
								type="button"
								role="tab"
								id="sm-tab-{id}"
								class="tab"
								class:tab-active={tab === id}
								aria-selected={tab === id}
								aria-controls="sm-tabpanel"
								tabindex={tab === id ? 0 : -1}
								onclick={() => (tab = id)}>{label()}</button
							>
						{/each}
					</div>
					<div id="sm-tabpanel" role="tabpanel" aria-labelledby="sm-tab-{tab}">
						{#if tab === 'source'}
							<p class="bb-subtle mb-1 text-xs">
								v{shown.version} · {m.sm_hash_label({ hash: shown.hash.slice(0, 8) })} · {when(
									shown.created_ms
								)}{shown.note ? ` · ${shown.note}` : ''}<Tip
									text={live
										? m.sm_source_readonly()
										: edited
											? m.sm_source_edit_hint()
											: m.sm_source_plain()}
								/>
							</p>
							<div
								class="h-[clamp(20rem,calc(100dvh-24rem),60rem)] overflow-hidden rounded-md border border-base-300"
							>
								<CodeMirror
									bind:this={editor}
									class="h-full"
									editable={!live}
									readonly={live}
									debounce_msecs={0}
									change={(text) => (draft = text)}
								/>
							</div>
						{:else if tab === 'versions'}
							<ul class="divide-y divide-base-300 text-sm">
								{#each [...versions].reverse() as v (v.version)}
									<li class="flex flex-wrap items-center gap-x-3 gap-y-1 py-2">
										<span class="w-10 font-medium tabular-nums">v{v.version}</span>
										<span class="bb-muted text-xs whitespace-nowrap">{when(v.created_ms)}</span>
										<span class="bb-muted text-xs whitespace-nowrap"
											>{v.author ? m.sm_by({ who: v.author }) : m.sm_by_unknown()}</span
										>
										<span
											class="bb-muted min-w-0 flex-1 truncate text-xs"
											title={v.note || m.sm_no_note()}>{v.note || m.sm_no_note()}</span
										>
										<code class="bb-subtle text-xs">{v.hash.slice(0, 8)}</code>
										{#if selected.active?.version === v.version}<span
												class="badge badge-soft badge-success badge-sm"
												>{m.sm_version_running()}</span
											>{/if}
										<button
											type="button"
											class="btn btn-xs btn-ghost"
											onclick={() => {
												void show(v.version);
												tab = 'source';
											}}>{m.sm_version_view()}</button
										>
										{#if !live && selected.active && v.version < selected.active.version}
											<button
												type="button"
												class="btn btn-xs"
												disabled={previewing}
												onclick={() => ask('rollback', v.version)}>{m.sc_rollback()}</button
											>
										{/if}
									</li>
								{/each}
							</ul>
						{:else if tab === 'diff'}
							<div class="mb-2 flex flex-wrap items-center gap-2 text-sm">
								<select
									class="select select-sm w-28"
									bind:value={diffA}
									aria-label={m.sc_diff_from()}
									>{#each versions as v, _i (_i)}<option value={v.version}>v{v.version}</option
										>{/each}</select
								>
								<Icon name="arrow-right" class="size-4 bb-subtle" />
								<select class="select select-sm w-28" bind:value={diffB} aria-label={m.sc_diff_to()}
									>{#each versions as v, _i (_i)}<option value={v.version}>v{v.version}</option
										>{/each}</select
								>
								<span class="bb-subtle text-xs tabular-nums"
									>{m.sc_diff_changed({ count: changedLines(diff) })}</span
								>
								{#if changedLines(diff) > 0}
									<button
										type="button"
										class="btn btn-ghost btn-xs ml-auto"
										onclick={() => (diffFull = !diffFull)}
										>{diffFull ? m.sm_diff_fold() : m.sm_diff_show_all()}</button
									>
								{/if}
							</div>
							{#if versions.length < 2}
								<p class="bb-muted text-sm">{m.sm_diff_pick()}</p>
							{:else if changedLines(diff) === 0}
								<p class="bb-muted text-sm">{m.sc_diff_none()}</p>
							{:else}
								<div
									class="sdiff max-h-96 overflow-auto rounded-md border border-base-300 font-mono text-xs leading-relaxed"
									role="table"
									aria-label={m.sc_tab_diff()}
								>
									{#each diffView as row, _i (_i)}
										{#if row.kind === 'skip'}
											<div class="sdiff-skip px-2 py-0.5 bb-subtle" role="row">
												… {m.sm_diff_hidden({ count: row.count })}
											</div>
										{:else}
											<div class="sdiff-{row.kind} flex" role="row">
												<span
													class="w-9 shrink-0 select-none px-1 text-right bb-subtle tabular-nums"
													>{row.a ?? ''}</span
												>
												<span
													class="w-9 shrink-0 select-none px-1 text-right bb-subtle tabular-nums"
													>{row.b ?? ''}</span
												>
												<span class="w-4 shrink-0 select-none text-center"
													>{row.kind === 'add' ? '+' : row.kind === 'del' ? '−' : ''}</span
												>
												<span class="min-w-0 flex-1 whitespace-pre-wrap break-words pr-2"
													>{row.text}</span
												>
											</div>
										{/if}
									{/each}
								</div>
							{/if}
						{:else if tab === 'run'}
							{#if live}
								<p class="bb-muted text-sm">{m.sm_live_readonly_hint()}</p>
							{:else}
								<div class="space-y-2">
									<label class="flex flex-col gap-1 text-xs"
										><span class="bb-muted"
											>{m.sc_run_params()}<Tip
												text={m.sm_run_params_help() + ' ' + m.sm_run_safe()}
											/></span
										>
										<textarea
											class="textarea textarea-sm w-full font-mono"
											rows="3"
											bind:value={params}
											spellcheck="false"
											aria-invalid={paramsInvalid}
										></textarea>
										{#if paramsInvalid}<span class="text-error" role="alert"
												>{m.sc_params_invalid()}</span
											>{/if}</label
									>
									{#if edited}<p class="text-warning text-xs">{m.sc_run_edited()}</p>{/if}
									<button
										type="button"
										class="btn btn-sm btn-primary"
										disabled={running || paramsInvalid}
										onclick={trial}
									>
										{#if running}<span class="loading loading-spinner loading-xs"
											></span>{:else}<Icon name="play" class="size-4" />{/if}{running
											? m.sc_running()
											: m.sc_run()}
									</button>
								</div>
								{#if runErr}
									{@const view = errorView(runErr)}
									<div
										role="alert"
										class="-mx-4 mt-3 space-y-1 border-y border-error bg-base-200/60 px-4 py-3 text-sm"
									>
										<p class="font-medium text-error">
											{m.sm_run_failed()} · {view.kind
												? errLabels[view.kind]()
												: m.sm_err_other()}{#if view.line}
												· {m.sm_run_where({ line: view.line })}{/if}
										</p>
										<p class="wrap-anywhere">{view.message}</p>
										<p class="wrap-anywhere">
											<span class="font-medium">{m.sm_run_fix()}：</span>{view.hint ??
												m.sm_run_no_hint()}
										</p>
										{#if view.kind !== 'params'}
											<button type="button" class="btn btn-xs mt-1" onclick={() => askFix(runErr!)}
												>{m.sm_run_ask_fix()}</button
											>
										{/if}
									</div>
								{/if}
								{#if runOut}
									{@const view = parseScriptOutput(runOut.output)}
									{@const notes = scriptNotes(runOut.output)}
									<div class="mt-3 space-y-2 text-sm">
										<p class="font-medium">
											{m.sm_run_ok()}
											<span class="bb-subtle font-normal tabular-nums"
												>{runOut.duration_ns
													? ` · ${(runOut.duration_ns / 1e6).toFixed(1)} ms`
													: ''}</span
											>
										</p>
										{#if runOut.intents?.length}<p class="text-warning text-xs">
												{m.sm_run_intents_note({ count: runOut.intents.length })}
											</p>{/if}
										{#if runOut.notices?.length}<p class="bb-muted text-xs">
												{m.sm_run_notices_note({ count: runOut.notices.length })}
											</p>{/if}
										{#if view}<ResultView {view} {live} chart={false} />{/if}
										{#each notes as note, _i (_i)}<p class="bb-muted wrap-anywhere">
												{note}
											</p>{/each}
										<details class="text-xs" open={!view}>
											<summary class="cursor-pointer font-medium">{m.sc_output()}</summary>
											<pre class="bb-json mt-1">{JSON.stringify(runOut.output, null, 2)}</pre>
										</details>
										{#if runOut.intents?.length}
											<details class="text-xs">
												<summary class="cursor-pointer font-medium"
													>{m.sc_intents({ count: runOut.intents.length })}</summary
												>
												<pre class="bb-json mt-1">{JSON.stringify(runOut.intents, null, 2)}</pre>
											</details>
										{/if}
										{#if runOut.logs?.length}
											<details class="text-xs">
												<summary class="cursor-pointer font-medium"
													>{m.sc_logs({ count: runOut.logs.length })}</summary
												>
												<pre class="bb-json mt-1">{runOut.logs
														.map((l) => `[${l.level}] ${l.text}`)
														.join('\n')}</pre>
											</details>
										{/if}
									</div>
								{/if}
							{/if}
						{:else}
							{@const mine = runs.filter((r) => r.name === selected.name)}
							{#if runsState === 'unavailable'}
								<p class="bb-muted text-sm">{m.sm_log_unavailable()}</p>
							{:else if runsState === 'error'}
								<p class="text-error text-sm" role="alert">{m.sm_log_error()}</p>
							{:else if !mine.length}
								<p class="bb-muted text-sm">{m.sm_log_empty()}</p>
							{:else}
								<ul class="divide-y divide-base-300 text-sm">
									{#each mine.slice(0, 50) as r (r.id)}
										<li class="py-2">
											<details>
												<summary
													class="flex cursor-pointer flex-wrap items-center gap-x-3 gap-y-0.5"
												>
													<span
														class="badge badge-sm badge-soft {r.ok
															? 'badge-success'
															: 'badge-error'}">{r.ok ? m.sm_log_ok() : m.sm_log_failed()}</span
													>
													<span class="bb-muted text-xs tabular-nums" title={when(r.time_ms)}
														>{ago(r.time_ms)}</span
													>
													<span class="bb-subtle text-xs"
														>{r.origin === 'script_run'
															? m.sm_log_origin_trial()
															: m.sm_log_origin_runtime()}{r.version
															? ` · v${r.version}`
															: ''}</span
													>
													{#if r.duration_ms !== undefined}<span
															class="bb-subtle text-xs tabular-nums"
															>{m.sm_log_ms({ ms: r.duration_ms })}</span
														>{/if}
													<span class="min-w-0 flex-1 truncate text-xs">{runBrief(r, 90)}</span>
												</summary>
												<div class="mt-1 space-y-1 text-xs">
													{#if r.error}<p class="text-error wrap-anywhere">
															{r.error_kind ? `${r.error_kind}: ` : ''}{r.error}
														</p>{/if}
													{#if r.output}<pre class="bb-json">{r.output}</pre>{/if}
													{#if r.logs?.length}<pre class="bb-json">{r.logs.join('\n')}</pre>{/if}
												</div>
											</details>
										</li>
									{/each}
								</ul>
							{/if}
						{/if}
					</div>
				</Panel>
			{/if}
		</div>
	{/if}
</div>

<style>
	.script-row {
		transition: background-color 150ms var(--bb-ease);
	}
	.script-row:hover {
		background: var(--bb-hover);
	}
	.script-row.is-current {
		background: var(--bb-selected);
	}
	.script-row:focus-visible {
		outline: 2px solid var(--color-primary);
		outline-offset: -2px;
	}
	.sdiff-add {
		background: color-mix(in oklch, var(--color-primary) 12%, transparent);
	}
	.sdiff-del {
		background: color-mix(in oklch, var(--color-base-content) 8%, transparent);
		color: var(--bb-muted);
	}
	.sdiff-skip {
		background: var(--color-base-200);
	}
</style>
