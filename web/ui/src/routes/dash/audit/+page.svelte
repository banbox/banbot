<script lang="ts">
	import { page } from '$app/state';
	import { untrack } from 'svelte';
	import * as m from '$lib/paraglide/messages';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { liveActions, remoteAudit, type AuditRecord } from '$lib/dash/ops';
	import { acc } from '$lib/dash/store';
	import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import McpCalls from '$lib/dash/McpCalls.svelte';
	import { diagnosticFailure, readDiagnostics } from '$lib/dash/diagnostics';
	import { filterAudit } from '$lib/dash/diagnostic-evidence';
	import { localizeHref } from '$lib/paraglide/runtime';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState, StatusBadge, Trunc, normalizeStatus } from '$lib/ui';

	const tabs = [
		{ id: 'audit', title: m.live_audit },
		{ id: 'calls', title: m.ux11_calls_tab }
	] as const;
	let tab = $state<'audit' | 'calls'>(
		typeof window !== 'undefined' && page.url.searchParams.get('tab') === 'calls'
			? 'calls'
			: 'audit'
	);
	function tabKey(event: KeyboardEvent) {
		if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
		event.preventDefault();
		tab = tab === 'audit' ? 'calls' : 'audit';
		document.getElementById(`audit-tab-${tab}`)?.focus();
	}
	const sources = ['web', 'telegram', 'cli', 'mcp'];
	const actions = [
		'close_order',
		'trading_switch',
		...liveActions,
		'set_position_mode',
		'unfreeze_risk',
		'align_exchange',
		'kill_switch',
		'advice_posture',
		'script_activate',
		'script_disable',
		'script_rollback',
		'script_enter',
		'script_exit',
		'config_edit',
		'test_notifications'
	];
	const sourceLabels: Record<string, () => string> = {
		web: m.audit_src_web,
		telegram: m.audit_src_telegram,
		cli: m.audit_src_cli,
		mcp: m.audit_src_mcp
	};
	const actionLabels: Record<string, () => string> = {
		close_order: m.approvals_action_close,
		trading_switch: m.audit_act_trading_switch,
		force_enter: m.approvals_action_enter,
		set_job_params: m.approvals_action_params,
		set_job_enabled: m.audit_act_set_job_enabled,
		set_entry_pause: m.audit_act_set_entry_pause,
		set_position_mode: m.audit_act_set_position_mode,
		unfreeze_risk: m.audit_act_unfreeze_risk,
		align_exchange: m.audit_act_align_exchange,
		kill_switch: m.audit_act_kill_switch,
		advice_posture: m.ux7_audit_advice_posture,
		script_activate: m.ux7_audit_script_activate,
		script_disable: m.ux7_audit_script_disable,
		script_rollback: m.ux7_audit_script_rollback,
		script_enter: m.ux7_audit_script_enter,
		script_exit: m.ux7_audit_script_exit,
		config_edit: m.ux7_audit_config_edit,
		test_notifications: m.ux7_audit_test_notifications
	};
	// Audit outcomes that no status badge knows.
	const outcomeLabels: Record<string, () => string> = {
		idempotent: m.audit_st_idempotent,
		in_progress: m.audit_st_in_progress,
		rate_limited: m.audit_st_rate_limited,
		tripped: m.audit_st_tripped,
		reset: m.audit_st_reset
	};
	const sourceLabel = (v: string) => sourceLabels[v]?.() ?? v;
	const actionLabel = (v: string) => actionLabels[v]?.() ?? v;
	let filters = $state({ source: '', actor: '', action: '' });
	// hours back from the last load; 0 is the newest records
	let range = $state(0);
	// the range of the loaded records, which further pages keep
	let span: { from_ms?: number; to_ms?: number } = {};
	let cursor = $state('');
	let records = $state<AuditRecord[]>([]);
	let dropped = $state<number>();
	let loading = $state(true);
	let error = $state<ReturnType<typeof diagnosticFailure>>();
	let request = 0;
	const linked = $derived(
		readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams())
	);
	const scoped = $derived(
		Boolean(
			linked.order_id ||
			linked.pair ||
			linked.strategy ||
			linked.tf ||
			linked.start_ms ||
			linked.end_ms
		)
	);
	const visibleRecords = $derived(filterAudit(records, linked));

	// 展开的记录，按对象引用记录；重新加载后自动收起
	let expanded = $state.raw(new Set<AuditRecord>());
	const filtered = $derived(
		Boolean(filters.source || filters.actor.trim() || filters.action || range)
	);

	function toggle(record: AuditRecord) {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- $state.raw snapshot replaced wholesale; never mutated in place
		const next = new Set(expanded);
		if (!next.delete(record)) next.add(record);
		expanded = next;
	}

	function statusTone(status: string) {
		if (/fail|error|denied|reject|forbid/i.test(status)) return 'badge-error';
		if (/partial|unknown|pending|uncertain|timeout/i.test(status)) return 'badge-warning';
		if (/^(ok|success|succeeded|done|submitted)$/i.test(status)) return 'badge-success';
		return '';
	}

	function hasDetail(record: AuditRecord) {
		return Boolean(
			record.job ||
			record.order_id ||
			record.parameters?.length ||
			record.side ||
			record.until_ms ||
			record.enabled !== undefined ||
			record.error_code ||
			record.close_num ||
			record.fail_num ||
			record.script ||
			record.advice
		);
	}

	function clearFilters() {
		filters = { source: '', actor: '', action: '' };
		range = 0;
		void loadAudit();
	}

	let actorTimer: ReturnType<typeof setTimeout> | undefined;
	function queueActor() {
		clearTimeout(actorTimer);
		actorTimer = setTimeout(() => void loadAudit(), 300);
	}

	async function loadAudit(more = false) {
		clearTimeout(actorTimer);
		loading = true;
		error = undefined;
		const account = $acc;
		const version = ++request;
		const asked = scoped || range ? 200 : 100;
		if (!more) {
			// a fixed end keeps the pages of a range apart while new records arrive
			const now = Date.now();
			span = range ? { from_ms: now - range * 3_600_000, to_ms: now + 1 } : {};
		}
		const rsp = await remoteAudit({
			...filters,
			actor: filters.actor.trim(),
			limit: asked,
			...span,
			...(more ? { cursor } : {})
		});
		if (account !== $acc || version !== request) return;
		const got: AuditRecord[] = rsp.code === 200 && Array.isArray(rsp.records) ? rsp.records : [];
		records = more ? [...records, ...got] : got;
		cursor = range && rsp.code === 200 ? (rsp.next_cursor ?? '') : '';
		dropped = rsp.code === 200 && typeof rsp.dropped === 'number' ? rsp.dropped : undefined;
		if (rsp.code !== 200) error = diagnosticFailure(rsp.code, rsp.msg);
		loading = false;
	}

	$effect(() => {
		void linked;
		if (!$acc.token) return;
		untrack(() => {
			void loadAudit();
		});
		return () => {
			request++;
			clearTimeout(actorTimer);
		};
	});
</script>

<div class="bb-page">
	<PageHeader
		title={m.live_audit()}
		description={tab === 'calls'
			? m.ux11_calls_desc()
			: scoped
				? m.diag_audit_scope()
				: m.audit_desc()}
	>
		{#snippet meta()}
			{#if dropped !== undefined && tab === 'audit'}
				<span
					class="badge badge-soft badge-sm h-auto {dropped > 0 ? 'badge-warning' : ''}"
					role="status">{m.live_audit_dropped({ count: dropped })}</span
				>
			{/if}
		{/snippet}
		{#snippet actions()}
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/approvals')}
				>{m.approvals_title()}</a
			>
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/inspect')}>{m.inspect_title()}</a>
			{#if tab === 'audit'}
				<button
					type="button"
					class="btn btn-sm"
					onclick={() => loadAudit()}
					disabled={loading || !$acc.token}
				>
					{#if loading && $acc.token}<span
							class="loading loading-spinner loading-xs"
							aria-hidden="true"
						></span>{:else}<Icon name="refresh" class="size-4" />{/if}
					{m.refresh()}
				</button>
			{/if}
		{/snippet}
		<DiagnosticLinks current="audit" />
	</PageHeader>

	<div class="tabs tabs-border" role="tablist" tabindex="-1" onkeydown={tabKey}>
		{#each tabs as { id, title } (id)}
			<button
				type="button"
				role="tab"
				id="audit-tab-{id}"
				class="tab"
				class:tab-active={tab === id}
				aria-selected={tab === id}
				aria-controls="audit-panel"
				tabindex={tab === id ? 0 : -1}
				onclick={() => (tab = id)}>{title()}</button
			>
		{/each}
	</div>

	<div
		id="audit-panel"
		role="tabpanel"
		aria-labelledby="audit-tab-{tab}"
		class="flex min-w-0 flex-col gap-3"
	>
		{#if tab === 'calls'}
			<McpCalls />
		{:else}
			<form
				class="bb-toolbar"
				onsubmit={(event) => {
					event.preventDefault();
					loadAudit();
				}}
			>
				<label class="flex items-center gap-1.5 text-xs">
					<span class="bb-muted">{m.ux7_audit_range()}</span>
					<select
						class="select select-sm w-36"
						value={String(range)}
						onchange={(event) => {
							range = Number(event.currentTarget.value);
							loadAudit();
						}}
					>
						<option value="0">{m.all()}</option>
						<option value="1">{m.ux7_audit_hour()}</option>
						<option value="24">{m.ux7_audit_day()}</option>
					</select>
				</label>
				<label class="flex items-center gap-1.5 text-xs">
					<span class="bb-muted">{m.live_audit_source()}</span>
					<select
						class="select select-sm w-28"
						bind:value={filters.source}
						onchange={(event) => {
							filters.source = event.currentTarget.value;
							loadAudit();
						}}
					>
						<option value="">{m.all()}</option>
						{#each sources as source (source)}
							<option value={source}>{sourceLabel(source)}</option>
						{/each}
					</select>
				</label>
				<label class="flex items-center gap-1.5 text-xs">
					<span class="bb-muted">{m.actions()}</span>
					<select
						class="select select-sm w-40"
						bind:value={filters.action}
						onchange={(event) => {
							filters.action = event.currentTarget.value;
							loadAudit();
						}}
					>
						<option value="">{m.all()}</option>
						{#each actions as action (action)}
							<option value={action}>{actionLabel(action)}</option>
						{/each}
					</select>
				</label>
				<label class="flex items-center gap-1.5 text-xs">
					<span class="bb-muted">{m.live_audit_actor()}</span>
					<input
						class="input input-sm w-36"
						type="search"
						bind:value={filters.actor}
						title={m.audit_status_filter_hint()}
						oninput={queueActor}
					/>
				</label>
				{#if filtered}
					<button type="button" class="btn btn-ghost btn-xs" onclick={clearFilters}
						>{m.audit_clear_filters()}</button
					>
				{/if}
			</form>

			<Panel
				title={m.live_audit()}
				count={$acc.token && !error ? visibleRecords.length : undefined}
				flush
			>
				{#snippet actions()}
					<span class="bb-subtle text-xs">{$displayTimezone}</span>
				{/snippet}
				{#if !$acc.token}
					<EmptyState icon="clipboard-check" title={m.u6_hub_no_account()}>
						<a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
					</EmptyState>
				{:else if error}
					<div class="p-4"><DiagnosticError state={error} /></div>
				{:else if loading && !records.length}
					<p class="flex items-center gap-2 p-4 text-[0.8125rem] bb-muted" role="status">
						<span class="loading loading-spinner loading-xs" aria-hidden="true"
						></span>{m.live_loading_audit()}
					</p>
				{:else if !visibleRecords.length}
					<EmptyState
						icon="clipboard-check"
						title={m.no_data()}
						description={filtered || scoped
							? m.dash_audit_no_match_desc()
							: m.dash_audit_empty_desc()}
					/>
				{:else}
					<div
						class="bb-scroll-x overflow-auto transition-opacity {loading
							? 'pointer-events-none opacity-60'
							: ''}"
						aria-busy={loading}
					>
						<table class="table table-sm table-pin-rows">
							<thead>
								<tr>
									<th class="w-0"><span class="sr-only">{m.details()}</span></th>
									<th title={$displayTimezone}>{m.time()}</th><th>{m.live_audit_source()}</th><th
										>{m.live_audit_actor()}</th
									>
									<th>{m.actions()}</th><th>{m.status()}</th><th>{m.live_audit_target()}</th>
								</tr>
							</thead>
							<tbody>
								{#each visibleRecords as record (record)}
									{@const open = expanded.has(record)}
									{@const detail = hasDetail(record)}
									<tr
										class={detail ? 'cursor-pointer' : ''}
										onclick={detail ? () => toggle(record) : undefined}
									>
										<td class="pr-0">
											{#if detail}
												<button
													type="button"
													class="btn btn-ghost btn-xs btn-square"
													aria-expanded={open}
													aria-label={open ? m.dash_hide_details() : m.dash_show_details()}
													onclick={(event) => {
														event.stopPropagation();
														toggle(record);
													}}
												>
													<Icon name={open ? 'chevron-down' : 'chevron-right'} class="size-3.5" />
												</button>
											{/if}
										</td>
										<td class="whitespace-nowrap">{fmtTime(record.time_ms, $displayTimezone)}</td>
										<td
											><span
												class="badge badge-soft badge-sm whitespace-nowrap"
												title={record.source}>{sourceLabel(record.source)}</span
											></td
										>
										<td><Trunc text={record.actor} max="12rem" /></td>
										<td class="whitespace-nowrap" title={record.action}
											>{actionLabel(record.action)}</td
										>
										<td title={record.status}>
											{#if normalizeStatus(record.status)}
												<StatusBadge status={record.status} />
											{:else}
												<span
													class="badge badge-soft badge-sm h-auto {outcomeLabels[record.status]
														? 'whitespace-nowrap'
														: 'max-w-48 wrap-anywhere'} {statusTone(record.status)}"
													>{outcomeLabels[record.status]?.() ?? record.status}</span
												>
											{/if}
										</td>
										<td class="max-w-[28rem]">
											{#if record.job}
												<span class="flex min-w-0 items-baseline gap-2">
													<span class="font-medium whitespace-nowrap">{record.job.pair}</span>
													<Trunc
														class="bb-subtle"
														text="{record.job.tf} · {record.job.strategy}"
														max="16rem"
													/>
													{#if record.order_id}<span class="font-mono text-xs whitespace-nowrap"
															>#{record.order_id}</span
														>{/if}
												</span>
											{:else if record.order_id}
												<span class="font-mono text-xs whitespace-nowrap">#{record.order_id}</span>
											{:else if record.parameters?.length}
												<Trunc text={record.parameters.join(', ')} max="24rem" />
											{:else if record.until_ms}{fmtTime(record.until_ms, $displayTimezone)}
											{:else}<span class="bb-subtle">-</span>{/if}
										</td>
									</tr>
									{#if open}
										<tr class="bg-base-200">
											<td></td>
											<td colspan="6" class="py-3">
												<dl class="bb-dl max-w-3xl">
													{#if record.order_id}
														<dt>{m.order_id()}</dt>
														<dd class="flex flex-wrap items-center gap-x-3 gap-y-1">
															<span>#{record.order_id}</span>
															<DiagnosticLinks
																current="audit"
																compact
																targets={['order']}
																selection={{ order_id: String(record.order_id) }}
															/>
														</dd>
													{/if}
													{#if record.parameters?.length}
														<dt>{m.live_job_parameters()}</dt>
														<dd><pre class="bb-json">{record.parameters.join(', ')}</pre></dd>
													{/if}
													{#if record.enabled !== undefined}
														<dt>{m.status()}</dt>
														<dd>
															{record.enabled ? m.u6_settings_enabled() : m.u6_settings_disabled()}
														</dd>
													{/if}
													{#if record.side}
														<dt>{m.side()}</dt>
														<dd>{record.side}</dd>
														<dt>{m.cost()}</dt>
														<dd>{record.cost ?? '-'}</dd>
													{/if}
													{#if record.script}
														<dt>{m.ux7_audit_script()}</dt>
														<dd class="wrap-anywhere">{record.script}</dd>
													{/if}
													{#if record.advice}
														<dt>{m.ux7_audit_posture()}</dt>
														<dd class="wrap-anywhere">
															<bdi>{record.advice.policy}</bdi> ·
															<bdi>{record.advice.instrument}</bdi>
															{#if record.advice.verdict}
																· {record.advice.verdict.action} · {record.advice.verdict.ratio}
															{:else if !record.advice.decision_id}
																· {m.ux7_audit_refused()}
															{/if}
														</dd>
													{/if}
													{#if record.close_num || record.fail_num}
														<dt>{m.ux7_audit_outcome()}</dt>
														<dd>
															{m.ux7_audit_counts({
																close: record.close_num ?? 0,
																fail: record.fail_num ?? 0
															})}
														</dd>
													{/if}
													{#if record.error_code}
														<dt>{m.ux7_audit_error_code()}</dt>
														<dd>
															{record.error_code}
															<span class="block text-xs bb-muted">{m.ux7_audit_error_hint()}</span>
														</dd>
													{/if}
													{#if record.until_ms}
														<dt>{m.exec_entry_until()}</dt>
														<dd>{fmtTime(record.until_ms, $displayTimezone)}</dd>
													{/if}
												</dl>
											</td>
										</tr>
									{/if}
								{/each}
							</tbody>
						</table>
					</div>
				{/if}
				{#if cursor && !error}
					<div class="border-t border-base-300 p-2 text-center">
						<button
							type="button"
							class="btn btn-sm"
							disabled={loading}
							onclick={() => loadAudit(true)}>{m.ux8_audit_range_more()}</button
						>
					</div>
				{/if}
			</Panel>
		{/if}
	</div>
</div>
