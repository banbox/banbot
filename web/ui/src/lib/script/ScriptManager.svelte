<script lang="ts">
	// Script management: list, versions, diff, capabilities, trial run, activate/rollback/disable.
	// Research (live=false) can change state after confirmation. Live (live=true) is read-only;
	// changes there go through dashboard approvals.
	import { onMount, untrack } from 'svelte';
	import CodeMirror from '$lib/dev/CodeMirror.svelte';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState } from '$lib/ui';
	import ResultView from '$lib/agent/ResultView.svelte';
	import { parseResultView } from '$lib/agent/result';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { fmtDateStr } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { approvalList } from '$lib/dash/approvals';
	import * as m from '$lib/paraglide/messages.js';
	import { diffLines, changedLines } from './diff';
	import {
		ALL_CAPS, SENSITIVE_CAPS, scriptApi,
		type Capability, type ConfirmDecision, type RunOutput, type ScriptAction, type ScriptErr, type ScriptRow, type ScriptVersion
	} from './api';

	let { live }: { live: boolean } = $props();
	const api = $derived(scriptApi(live));

	type Tab = 'source' | 'versions' | 'diff' | 'caps' | 'run';
	let rows = $state<ScriptRow[]>([]);
	let loading = $state(true);
	let failure = $state('');
	let current = $state<string>();
	let versions = $state<ScriptVersion[]>([]);
	let shown = $state<ScriptVersion>();
	let tab = $state<Tab>('source');
	let editor = $state<CodeMirror>();
	let draft = $state('');
	let diffA = $state(0);
	let diffB = $state(0);
	let diffSources = $state<[string, string]>(['', '']);
	let params = $state('{}');
	let running = $state(false);
	let runOut = $state<RunOutput>();
	let runErr = $state<ScriptErr>();
	let confirming = $state<{ action: ScriptAction; version: number; decision: ConfirmDecision }>();
	let acked = $state(false);
	let notice = $state('');

	const selected = $derived(rows.find((r) => r.name === current));
	const edited = $derived(!!shown && draft !== (shown.source ?? ''));
	const diff = $derived(diffLines(diffSources[0], diffSources[1]));
	const pending = $derived($approvalList?.data?.enabled ? $approvalList.data.pending_count : 0);
	const when = (ms: number) => (ms ? fmtDateStr(ms, 'YYYY-MM-DD HH:mm', $displayTimezone) : '');
	const capLabels: Record<Capability, () => string> = {
		'data.read': m.sc_cap_data_read, query: m.sc_cap_query, notify: m.sc_cap_notify, trade: m.sc_cap_trade,
		ui: m.sc_cap_ui, kv: m.sc_cap_kv, net: m.sc_cap_net
	};
	const tabs: [Tab, () => string][] = [
		['source', m.sc_tab_source], ['versions', m.sc_tab_versions], ['diff', m.sc_tab_diff],
		['caps', m.sc_tab_caps], ['run', m.sc_tab_run]
	];

	async function load() {
		loading = true;
		failure = '';
		const rsp = await api.list();
		loading = false;
		if (rsp.code !== 200) {
			failure = rsp.msg || String(rsp.code);
			return;
		}
		rows = (rsp.data ?? []) as ScriptRow[];
		if (!current || !rows.some((r) => r.name === current)) await select(rows[0]?.name);
	}

	async function select(name?: string) {
		current = name;
		versions = [];
		shown = undefined;
		runOut = runErr = undefined;
		confirming = undefined;
		if (!name) return;
		const rsp = await api.history(name);
		if (rsp.code !== 200) {
			failure = rsp.msg || String(rsp.code);
			return;
		}
		versions = (rsp.data ?? []) as ScriptVersion[];
		const last = versions.at(-1);
		diffB = last?.version ?? 0;
		diffA = versions.at(-2)?.version ?? diffB;
		if (last) await show(last.version);
	}

	async function show(version: number) {
		if (!current) return;
		const rsp = await api.get(current, version);
		if (rsp.code !== 200) {
			failure = rsp.msg || String(rsp.code);
			return;
		}
		shown = rsp.data as ScriptVersion;
		draft = shown.source ?? '';
	}

	async function compare() {
		if (!current) return;
		const [a, b] = await Promise.all([api.get(current, diffA), api.get(current, diffB)]);
		diffSources = [(a.data as ScriptVersion)?.source ?? '', (b.data as ScriptVersion)?.source ?? ''];
	}

	$effect(() => {
		if (tab === 'diff' && diffA && diffB) void compare();
	});
	$effect(() => {
		// Only reload the editor when the tab/version changes, never on keystrokes.
		if (tab === 'source' && editor && shown) {
			const view = shown, name = current;
			untrack(() => editor?.setValue(`${name}.js`, draft || view.source || ''));
		}
	});

	async function trial() {
		if (!shown || running) return;
		let parsed: unknown = {};
		try {
			parsed = JSON.parse(params || '{}');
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
		if (rsp.code !== 200) runErr = { kind: 'request', message: rsp.msg || String(rsp.code) };
		else if (rsp.error) runErr = rsp.error as ScriptErr;
		else runOut = (rsp.data ?? {}) as RunOutput;
	}

	async function ask(action: ScriptAction, version: number) {
		if (!current || live) return;
		notice = '';
		acked = false;
		const rsp = await api.preview(action, current, version);
		if (rsp.code !== 200) {
			notice = rsp.msg || String(rsp.code);
			return;
		}
		confirming = { action, version, decision: (rsp.data ?? { required: false }) as ConfirmDecision };
	}

	async function apply() {
		if (!confirming || !current) return;
		const { action, version, decision } = confirming;
		if (decision.blocked || (decision.required && !acked)) return;
		const rsp = await api.apply(action, current, version, decision.required);
		if (rsp.code !== 200) {
			notice = rsp.msg || String(rsp.code);
			return;
		}
		confirming = undefined;
		notice = m.sc_done();
		await load();
	}

	onMount(() => void load());
	const actionLabel: Record<ScriptAction, () => string> = {
		activate: m.sc_activate, rollback: m.sc_rollback, disable: m.sc_disable
	};
</script>

<div class="flex min-w-0 flex-1 flex-col gap-4 p-4">
	<PageHeader title={m.sc_title()} description={live ? m.sc_live_readonly() : m.sc_desc()}>
		{#snippet actions()}
			{#if live}
				<a class="btn btn-sm" href={localizeHref('/dash/approvals')}>
					<Icon name="clipboard-check" class="size-4" />{m.sc_approvals_link()}
					{#if pending}<span class="badge badge-warning badge-sm">{pending}</span>{/if}
				</a>
			{/if}
			<button type="button" class="btn btn-sm" onclick={load}><Icon name="refresh" class="size-4" />{m.refresh()}</button>
		{/snippet}
	</PageHeader>

	{#if failure}
		<EmptyState tone="error" title={m.sc_load_failed({ reason: failure })} description={m.sc_endpoint_hint()} />
	{:else if loading}
		<p role="status" class="bb-muted"><span class="loading loading-spinner loading-xs"></span> {m.loading()}</p>
	{:else if !rows.length}
		<EmptyState title={m.sc_empty()} description={m.sc_empty_desc()} icon="code" />
	{:else}
		<div class="grid min-h-0 gap-4 lg:grid-cols-[18rem_minmax(0,1fr)]">
			<Panel title={m.sc_list()} count={rows.length} flush>
				<ul class="divide-y divide-base-300" aria-label={m.sc_list()}>
					{#each rows as row (row.name)}
						<li>
							<button type="button" class="flex w-full flex-col gap-0.5 px-3 py-2 text-left hover:bg-base-200"
								class:bg-base-200={row.name === current} aria-current={row.name === current} onclick={() => select(row.name)}>
								<span class="flex items-center gap-2">
									<code class="min-w-0 flex-1 truncate text-sm font-medium">{row.name}</code>
									{#if row.active}<span class="badge badge-success badge-soft badge-sm">{m.sc_active()}</span>{/if}
								</span>
								<span class="bb-subtle text-xs">{row.slot} · v{row.version}{row.active ? ` (${m.sc_active()} v${row.active.version})` : ''}</span>
								{#if row.capabilities?.includes('trade')}
									<span class="text-warning text-xs">{capLabels.trade()}</span>
								{/if}
							</button>
						</li>
					{/each}
				</ul>
			</Panel>

			{#if selected && shown}
				<Panel title={`${selected.name} · v${shown.version}`}>
					{#snippet actions()}
						{#if !live}
							<button type="button" class="btn btn-sm btn-primary" onclick={() => ask('activate', shown!.version)}>{m.sc_activate()}</button>
							{#if selected.active && selected.active.version !== shown?.version}
								<button type="button" class="btn btn-sm" onclick={() => ask('rollback', shown!.version)}>{m.sc_rollback()}</button>
							{/if}
							{#if selected.active}
								<button type="button" class="btn btn-sm btn-ghost" onclick={() => ask('disable', selected.active!.version)}>{m.sc_disable()}</button>
							{/if}
						{/if}
					{/snippet}

					{#if confirming}
						<div class="mb-3 space-y-2 rounded-md border border-warning p-3 text-sm" role="alertdialog" aria-label={m.sc_confirm_title()}>
							<p class="font-semibold">{actionLabel[confirming.action]()} · v{confirming.version}</p>
							{#if confirming.decision.blocked}
								<p class="text-error">{m.sc_blocked({ reason: confirming.decision.blocked_why ?? '' })}</p>
							{:else if confirming.decision.required}
								<p class="font-medium">{m.sc_confirm_title()}</p>
							{/if}
							{#if confirming.decision.reasons?.length}
								<ul class="list-disc pl-5">{#each confirming.decision.reasons as r}<li>{r}</li>{/each}</ul>
							{/if}
							{#if confirming.decision.preview_hints?.length}
								<p class="bb-subtle text-xs">{m.sc_confirm_hints()}</p>
								<ul class="list-disc pl-5">{#each confirming.decision.preview_hints as h}<li>{h}</li>{/each}</ul>
							{/if}
							{#if confirming.decision.required && !confirming.decision.blocked}
								<label class="flex items-center gap-2"><input type="checkbox" class="checkbox checkbox-sm" bind:checked={acked} />{m.sc_confirm_ack()}</label>
							{/if}
							<div class="flex gap-2">
								<button type="button" class="btn btn-sm btn-primary"
									disabled={confirming.decision.blocked || (confirming.decision.required && !acked)} onclick={apply}>{m.sc_confirm_do()}</button>
								<button type="button" class="btn btn-sm btn-ghost" onclick={() => (confirming = undefined)}>{m.cancel()}</button>
							</div>
						</div>
					{/if}
					{#if notice}<p role="status" class="bb-muted mb-2 wrap-anywhere text-sm">{notice}</p>{/if}

					<div role="tablist" class="tabs tabs-border mb-3">
						{#each tabs as [id, label]}
							<button type="button" role="tab" class="tab" class:tab-active={tab === id} aria-selected={tab === id} onclick={() => (tab = id)}>{label()}</button>
						{/each}
					</div>

					{#if tab === 'source'}
						<p class="bb-subtle mb-1 text-xs">{shown.hash.slice(0, 12)} · {when(shown.created_ms)}{shown.note ? ` · ${shown.note}` : ''}</p>
						<div class="h-96 overflow-hidden rounded-md border border-base-300">
							<CodeMirror bind:this={editor} class="h-full" editable={!live} readonly={live} debounce_msecs={0}
								change={(text) => (draft = text)} />
						</div>
					{:else if tab === 'versions'}
						<ul class="divide-y divide-base-300 text-sm">
							{#each [...versions].reverse() as v (v.version)}
								<li class="flex items-center gap-2 py-1.5">
									<button type="button" class="link min-w-0 flex-1 text-left" onclick={() => { void show(v.version); tab = 'source'; }}>
										v{v.version} <span class="bb-subtle text-xs">{v.hash.slice(0, 8)} · {when(v.created_ms)}{v.note ? ` · ${v.note}` : ''}</span>
									</button>
									{#if selected.active?.version === v.version}<span class="badge badge-success badge-soft badge-sm">{m.sc_active()}</span>{/if}
									{#if !live && selected.active && selected.active.version !== v.version}
										<button type="button" class="btn btn-xs" onclick={() => ask('rollback', v.version)}>{m.sc_rollback()}</button>
									{/if}
								</li>
							{/each}
						</ul>
					{:else if tab === 'diff'}
						<div class="mb-2 flex flex-wrap items-center gap-2 text-sm">
							<select class="select select-sm w-28" bind:value={diffA} aria-label={m.sc_diff_from()}>{#each versions as v}<option value={v.version}>v{v.version}</option>{/each}</select>
							<span aria-hidden="true">→</span>
							<select class="select select-sm w-28" bind:value={diffB} aria-label={m.sc_diff_to()}>{#each versions as v}<option value={v.version}>v{v.version}</option>{/each}</select>
							<span class="bb-subtle text-xs">{m.sc_diff_changed({ count: changedLines(diff) })}</span>
						</div>
						{#if changedLines(diff) === 0}
							<p class="bb-muted text-sm">{m.sc_diff_none()}</p>
						{:else}
							<pre class="max-h-96 overflow-auto rounded-md border border-base-300 text-xs leading-relaxed">{#each diff as row}<span
								class="block whitespace-pre-wrap px-2 {row.kind === 'add' ? 'bg-success/15' : row.kind === 'del' ? 'bg-error/15' : ''}"
								>{row.kind === 'add' ? '+ ' : row.kind === 'del' ? '- ' : '  '}{row.text}</span>{/each}</pre>
						{/if}
					{:else if tab === 'caps'}
						<ul class="space-y-1 text-sm">
							{#each ALL_CAPS as cap}
								{@const on = shown.capabilities?.includes(cap)}
								<li class="flex items-center gap-2" class:opacity-50={!on}>
									<Icon name={on ? 'check' : 'x'} class="size-4 {on && SENSITIVE_CAPS.has(cap) ? 'text-warning' : ''}" />
									<code class="w-20 text-xs">{cap}</code><span>{capLabels[cap]()}</span>
								</li>
							{/each}
						</ul>
						<p class="bb-subtle mt-2 text-xs">{m.sc_caps_note()}</p>
					{:else}
						{#if live}
							<p class="bb-muted text-sm">{m.sc_live_readonly()}</p>
						{:else}
							<div class="space-y-2">
								<label class="flex flex-col gap-1 text-xs"><span class="bb-muted">{m.sc_run_params()}</span>
									<textarea class="textarea textarea-sm w-full font-mono" rows="3" bind:value={params} spellcheck="false"></textarea></label>
								{#if edited}<p class="text-warning text-xs">{m.sc_run_edited()}</p>{/if}
								<p class="bb-subtle text-xs">{m.sc_run_note()}</p>
								<button type="button" class="btn btn-sm btn-primary" disabled={running} onclick={trial}>
									{#if running}<span class="loading loading-spinner loading-xs"></span>{/if}{running ? m.sc_running() : m.sc_run()}
								</button>
							</div>
							{#if runErr}
								<p role="alert" class="mt-2 text-sm text-error wrap-anywhere">{runErr.kind}: {runErr.message}{runErr.line ? ` (L${runErr.line})` : ''}{runErr.hint ? ` · ${runErr.hint}` : ''}</p>
							{/if}
							{#if runOut}
								{@const view = parseResultView(runOut.output)}
								<div class="mt-2 space-y-2 text-xs">
									<p class="bb-subtle">{runOut.dry_run ? m.sc_dry_run() : ''} {runOut.duration_ns ? `${(runOut.duration_ns / 1e6).toFixed(1)} ms` : ''}</p>
									{#if view}<ResultView {view} {live} chart={false} />{/if}
									<details open={!view}><summary class="cursor-pointer font-medium">{m.sc_output()}</summary>
										<pre class="max-h-60 overflow-auto whitespace-pre-wrap wrap-anywhere rounded-md bg-base-200 p-2">{JSON.stringify(runOut.output, null, 2)}</pre></details>
									{#if runOut.intents?.length}
										<details><summary class="cursor-pointer font-medium text-warning">{m.sc_intents({ count: runOut.intents.length })}</summary>
											<pre class="max-h-40 overflow-auto rounded-md bg-base-200 p-2">{JSON.stringify(runOut.intents, null, 2)}</pre></details>
									{/if}
									{#if runOut.logs?.length}
										<details><summary class="cursor-pointer font-medium">{m.sc_logs({ count: runOut.logs.length })}</summary>
											<pre class="max-h-40 overflow-auto rounded-md bg-base-200 p-2">{runOut.logs.map((l) => `[${l.level}] ${l.text}`).join('\n')}</pre></details>
									{/if}
								</div>
							{/if}
						{/if}
					{/if}
				</Panel>
			{/if}
		</div>
	{/if}
</div>
