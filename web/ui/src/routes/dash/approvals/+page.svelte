<script lang="ts">
	import { getContext, untrack } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { registerFocusTarget } from '$lib/agent/uibus';
	import { pageSelection } from '$lib/agent/context';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, EmptyState, Notice } from '$lib/ui';
	import { browser } from '$app/env';
	import { page } from '$app/state';
	import { goto } from '$app/navigation';
	import { localizeHref } from '$lib/paraglide/runtime';
	import * as m from '$lib/paraglide/messages';
	import { acc } from '$lib/dash/store';
	import { site } from '$lib/stores/site';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { fmtAmount } from '$lib/common';
	import { isApprovalID } from '$lib/dash/approval-id';
	import ClientKeyNotice from '$lib/dash/ClientKeyNotice.svelte';
	import {
		canVerifyApproval,
		canRejectApproval,
		type ApprovalReconciliation
	} from '$lib/dash/approval-reconciliation';
	import {
		decisionErrorKey,
		ruleCode,
		KNOWN_RULE_CODES,
		approvalDailyUsage,
		type DecisionErrorKey
	} from '$lib/dash/ai-safety-logic';
	import { reasonCodeText } from '$lib/dash/reason-text';
	import { dashboardUser } from '$lib/dash/request-account';
	import {
		approvalList,
		decideApproval,
		getApproval,
		refreshApprovals,
		loadMoreApprovals,
		type Approval,
		type ApprovalDecision
	} from '$lib/dash/approvals';

	const listHref = $derived(localizeHref('/dash/approvals'));
	const selected = $derived(
		browser ? (page.url.searchParams.get('id')?.toLowerCase() ?? null) : null
	);
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({ selection: selected ? pageSelection('approval', selected) : undefined });
		return () => setAgentContext?.({});
	});
	// The assistant can point at one approval; it opens the page, the decision stays with the person.
	$effect(() =>
		registerFocusTarget('approval', async (id) => {
			if (!isApprovalID(id)) return false;
			await goto(localizeHref('/dash/approvals?id=' + id.toLowerCase()));
			return true;
		})
	);
	const ready = $derived($site.apiReady && !!$acc.token && !!$acc.account);
	const session = $derived(JSON.stringify([$acc.url, $acc.account, $acc.token]));
	const user = $derived(dashboardUser($acc.token));
	const list = $derived($approvalList?.data);

	// 待审批与历史分两段展示，各自保持后端顺序
	const items = $derived(list?.items ?? []);
	const groups = $derived(
		[
			{
				key: 'pending',
				title: m.approvals_pending(),
				rows: items.filter((i) => i.status === 'pending')
			},
			{
				key: 'history',
				title: m.approvals_group_history(),
				rows: items.filter((i) => i.status !== 'pending')
			}
		].filter((g) => g.rows.length)
	);

	let detail = $state<Approval>();
	let detailSession = $state<string>();
	let detailCode = $state<number>();
	let password = $state('');
	let pendingDecision = $state.raw<{ session: string; decision: ApprovalDecision }>();
	let pendingRefresh = $state.raw<{ session: string }>();
	let notice = $state<{
		kind: 'conflict' | 'denied' | 'uncertain' | 'blocked';
		decision: ApprovalDecision;
		key?: DecisionErrorKey;
		rule?: string;
	}>();
	let detailRequest = 0;
	let now = $state(Date.now());
	$effect(() => {
		const timer = window.setInterval(() => (now = Date.now()), 1000);
		return () => window.clearInterval(timer);
	});
	const leftText = (ms: number) => {
		const secs = Math.ceil((ms - now) / 1000);
		if (secs <= 0) return m.ux7_ap_timeout();
		const left = secs < 60 ? `${secs}s` : `${Math.floor(secs / 60)}m ${secs % 60}s`;
		return m.ux7_ap_left({ left });
	};

	const busy = $derived(pendingDecision?.session === session);
	const refreshing = $derived(pendingRefresh?.session === session);
	const currentDetail = $derived(
		detailSession === session && detail?.id === selected ? detail : undefined
	);
	const canDecide = $derived(
		ready &&
			list?.enabled &&
			list.can_approve &&
			!!user &&
			currentDetail?.status === 'pending' &&
			user !== currentDetail.applicant
	);
	const canReject = $derived(
		ready && canRejectApproval(list, currentDetail?.status, user, currentDetail?.applicant)
	);
	const canVerify = $derived(
		ready &&
			!!user &&
			user !== currentDetail?.applicant &&
			canVerifyApproval(list?.can_verify, currentDetail?.reconciliation)
	);

	const statuses = {
		pending: m.approvals_pending,
		rejected: m.approvals_rejected,
		expired: m.approvals_expired,
		stale: m.approvals_stale,
		dispatching: m.approvals_dispatching,
		succeeded: m.approvals_succeeded,
		failed: m.approvals_failed,
		partial: m.approvals_partial,
		unknown: m.approvals_unknown
	};

	const actions: Record<string, () => string> = {
		close_order: m.approvals_action_close,
		close_all_orders: m.approvals_action_close_all,
		force_enter: m.approvals_action_enter,
		set_job_params: m.approvals_action_params,
		enable_job: m.approvals_action_enable_job,
		disable_job: m.approvals_action_disable_job,
		pause_entries: m.approvals_action_pause,
		resume_entries: m.approvals_action_resume
	};

	const hubStatuses: Record<string, () => string> = {
		hub_pending: m.approvals_dispatching,
		hub_acknowledged: m.approvals_hub_acknowledged,
		hub_rejected: m.approvals_rejected,
		not_executed: m.approvals_reconciliation_not_executed,
		submitted: m.approvals_submitted,
		skipped: m.approvals_target_skipped,
		stale: m.approvals_stale,
		unknown: m.approvals_unknown
	};

	const reconciliationConclusions = {
		executed: m.approvals_reconciliation_executed,
		not_executed: m.approvals_reconciliation_not_executed,
		needs_review: m.approvals_reconciliation_needs_review
	} satisfies Record<ApprovalReconciliation['conclusion'], () => string>;

	const reconciliationSources = {
		remote_idempotency: m.approvals_reconciliation_remote_idempotency,
		remote_audit: m.approvals_reconciliation_remote_audit,
		order_manager: m.approvals_reconciliation_order_manager,
		insufficient_evidence: m.approvals_reconciliation_insufficient_evidence
	} satisfies Record<ApprovalReconciliation['source'], () => string>;

	const statusTone = (status: Approval['status']) =>
		status === 'pending' || status === 'unknown' || status === 'partial'
			? 'badge-warning'
			: status === 'succeeded'
				? 'badge-success'
				: status === 'failed' || status === 'rejected'
					? 'badge-error'
					: status === 'dispatching'
						? 'badge-info'
						: 'badge-ghost';
	const hubTone = (status: string) =>
		status === 'hub_rejected'
			? 'badge-error'
			: status === 'unknown' || status === 'stale'
				? 'badge-warning'
				: status === 'submitted' || status === 'hub_acknowledged'
					? 'badge-success'
					: '';
	const conclusionTone = (conclusion: ApprovalReconciliation['conclusion']) =>
		conclusion === 'executed'
			? 'badge-success'
			: conclusion === 'needs_review'
				? 'badge-warning'
				: '';

	function detailHref(id: string) {
		return localizeHref('/dash/approvals?id=' + id);
	}

	function time(ms: number) {
		return fmtTime(ms, $displayTimezone);
	}

	function entryPauseTime(ms: number) {
		return ms === 0 ? m.approvals_entries_active() : time(ms);
	}

	async function loadDetail(id: string, keep = false) {
		const request = ++detailRequest;
		const activeSession = session;
		if (!keep) {
			detail = undefined;
			detailCode = undefined;
		}
		const response = await getApproval(id);
		if (request !== detailRequest || id !== selected || session !== activeSession) return;
		detail = response.item;
		detailSession = activeSession;
		detailCode = response.code;
	}

	$effect(() => {
		const id = selected;
		const activeSession = session;
		const canLoad = ready;
		untrack(() => {
			if (pendingDecision?.session !== activeSession) pendingDecision = undefined;
			if (pendingRefresh?.session !== activeSession) pendingRefresh = undefined;
			detailRequest++;
			detail = undefined;
			detailCode = undefined;
			password = '';
			notice = undefined;
			if (canLoad && activeSession && isApprovalID(id)) void loadDetail(id);
		});
		return () => {
			detailRequest++;
		};
	});

	async function refresh() {
		if (!ready || busy || refreshing) return;
		const pending = { session };
		pendingRefresh = pending;
		password = '';
		const id = selected;
		try {
			await Promise.all([refreshApprovals(), isApprovalID(id) ? loadDetail(id, true) : undefined]);
		} finally {
			if (pendingRefresh === pending) pendingRefresh = undefined;
		}
	}

	async function decide(decision: ApprovalDecision) {
		const id = selected;
		const allowed =
			decision === 'verify' ? canVerify : decision === 'reject' ? canReject : canDecide;
		if (!allowed || busy || refreshing || !password || !isApprovalID(id)) return;
		const activeSession = session;
		const request = detailRequest;
		const pending = { session: activeSession, decision };
		const confirmation = password;
		password = '';
		notice = undefined;
		pendingDecision = pending;
		try {
			const response = await decideApproval(id, decision, confirmation);
			if (session !== activeSession || pendingDecision !== pending) return;
			if (id === selected && request === detailRequest) {
				if (response.item) {
					detail = response.item;
				} else {
					const key = decisionErrorKey(response.code, response.msg);
					const kind = key
						? 'blocked'
						: response.code === 409
							? 'conflict'
							: response.code === 401 || response.code === 403
								? 'denied'
								: 'uncertain';
					notice = { kind, decision, key, rule: ruleCode(response.msg) };
					await Promise.all([loadDetail(id, true), refreshApprovals()]);
					return;
				}
			}
			await Promise.all([
				refreshApprovals(),
				id === selected && request !== detailRequest ? loadDetail(id, true) : undefined
			]);
		} finally {
			if (pendingDecision === pending) pendingDecision = undefined;
		}
	}

	const ruleTexts: Record<string, () => string> = {
		not_active: m.ais_rule_not_active,
		reduce_only: m.ais_rule_reduce_only,
		pair_not_allowed: m.ais_rule_pair_not_allowed,
		symbol_not_allowed: m.ais_rule_pair_not_allowed,
		strategy_not_allowed: m.ais_rule_strategy_not_allowed,
		order_limit: m.ais_rule_order_limit,
		cumulative_limit: m.ais_rule_cumulative_limit,
		daily_limit: m.ais_rule_daily_limit,
		param_not_allowed: m.ais_rule_param_not_allowed,
		no_rule: m.ais_rule_no_rule
	};
	const ruleText = (code: string | undefined) =>
		(code && (KNOWN_RULE_CODES as readonly string[]).includes(code)
			? ruleTexts[code]?.()
			: undefined) ?? m.ais_rule_other();
	const blockedTexts: Record<DecisionErrorKey, (rule?: string) => string> = {
		kill_switch: () => m.ais_err_kill_switch(),
		principal_paused: () => m.ais_err_paused(),
		daily_limit: () => m.ais_err_daily(),
		preview_changed: () => m.ais_err_preview(),
		rule: (rule) => m.ais_err_rule({ rule: ruleText(rule) }),
		busy: () => m.ais_err_approve_busy(),
		unavailable: () => m.ais_err_approve_unavailable()
	};

	function noticeText({ kind, decision, key, rule }: NonNullable<typeof notice>) {
		if (kind === 'blocked' && key) return blockedTexts[key](rule);
		if (kind === 'conflict') return m.approvals_conflict();
		if (decision === 'verify')
			return kind === 'denied' ? m.approvals_verify_denied() : m.approvals_verify_uncertain();
		return kind === 'denied' ? m.approvals_denied() : m.approvals_uncertain();
	}
</script>

{#snippet field(label: string, value: string | number | undefined)}
	{#if value !== undefined && value !== ''}
		<dt>{label}</dt>
		<dd>{value}</dd>
	{/if}
{/snippet}

{#snippet statusBadge(status: Approval['status'])}
	<span class="badge badge-soft badge-sm whitespace-nowrap {statusTone(status)}"
		>{statuses[status]?.() ?? m.approvals_unknown()}</span
	>
{/snippet}

{#snippet hubBadge(status: string)}
	<span class="badge badge-soft badge-sm whitespace-nowrap {hubTone(status)}"
		>{hubStatuses[status]?.() ?? m.approvals_unknown()}</span
	>
{/snippet}

<div class="bb-page">
	<PageHeader title={m.approvals_title()}>
		{#snippet meta()}
			{#if list?.enabled}
				<span class="badge badge-soft badge-sm {list.pending_count ? 'badge-warning' : ''}"
					>{m.approvals_pending_count({ count: list.pending_count })}</span
				>
			{:else if list}
				<span class="badge badge-soft badge-sm">{m.u6_hub_disabled()}</span>
			{/if}
		{/snippet}
		{#snippet actions()}
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/exec')}>{m.exec_title()}</a>
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/audit')}>{m.live_audit()}</a>
			<button
				type="button"
				class="btn btn-sm"
				onclick={refresh}
				disabled={!ready || busy || refreshing}
			>
				{#if refreshing}<span class="loading loading-spinner loading-xs" aria-hidden="true"
					></span>{:else}<Icon name="refresh" class="size-4" />{/if}
				{m.refresh()}
			</button>
		{/snippet}
	</PageHeader>

	{#if list?.kill_switch?.on}
		<p
			role="alert"
			class="flex flex-wrap items-center gap-x-3 gap-y-1 rounded-md border border-error bg-error/5 px-3 py-2 text-[0.8125rem]"
		>
			<Icon name="alert" class="size-4 shrink-0 text-error" />
			<span class="min-w-0 flex-1">{m.ais_ap_kill_banner()}</span>
			<a class="btn btn-xs" href={localizeHref('/dash/ai/safety')}>{m.ais_ap_open_safety()}</a>
		</p>
	{/if}

	{#if !ready && $site.apiReady}
		<EmptyState title={m.approvals_sign_in()}>
			<a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
		</EmptyState>
	{:else}
		<div class="bb-master-detail min-w-0">
			<section class="bb-panel" aria-label={m.dash_approvals_list()}>
				<div class="bb-panel-head">
					<h2 class="bb-panel-title">
						{m.dash_approvals_list()}{#if items.length}<span
								class="ml-2 font-normal tabular-nums bb-subtle">{items.length}</span
							>{/if}
					</h2>
				</div>
				{#if !$approvalList}
					<p role="status" class="flex items-center gap-2 p-4 text-[0.8125rem] bb-muted">
						<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
					</p>
				{:else if !list}
					<EmptyState tone="error" title={m.approvals_load_error()}>
						<button
							type="button"
							class="btn btn-sm"
							onclick={refresh}
							disabled={!ready || busy || refreshing}>{m.refresh()}</button
						>
					</EmptyState>
				{:else if items.length}
					<div class="max-h-72 overflow-y-auto lg:max-h-none">
						{#each groups as group (group.key)}
							{#if groups.length > 1}
								<h3
									class="border-b border-base-300 bg-base-200 px-4 py-1 text-xs font-medium bb-subtle"
								>
									{group.title} · {group.rows.length}
								</h3>
							{/if}
							<ul class="divide-y divide-base-300 border-b border-base-300 last:border-b-0">
								{#each group.rows as item (item.id)}
									<li>
										<a
											href={detailHref(item.id)}
											aria-current={selected === item.id ? 'true' : undefined}
											class="block px-4 py-2.5 text-[0.8125rem] transition-colors duration-150 {selected ===
											item.id
												? 'bg-[var(--bb-selected)]'
												: 'hover:bg-[var(--bb-hover)]'}"
										>
											<div class="flex items-start justify-between gap-2">
												<span class="min-w-0 wrap-anywhere font-medium"
													>{actions[item.action]?.() ?? item.action}</span
												>
												<span class="flex shrink-0 flex-wrap justify-end gap-1">
													{@render statusBadge(item.status)}
													{#if item.status === 'unknown'}<span
															class="badge badge-warning badge-sm whitespace-nowrap"
															>{m.ais_needs_verify()}</span
														>{/if}
												</span>
											</div>
											<p class="mt-1 wrap-anywhere text-xs bb-muted">
												{item.account} · {item.applicant}
											</p>
											<p class="text-xs tabular-nums bb-subtle">{time(item.created_at_ms)}</p>
										</a>
									</li>
								{/each}
							</ul>
						{/each}
					</div>
					{#if list.next_cursor}
						<div class="border-t border-base-300 p-2 text-center">
							<button
								type="button"
								class="btn btn-xs btn-ghost"
								onclick={loadMoreApprovals}
								disabled={!ready || busy || refreshing}>{m.load_more()}</button
							>
						</div>
					{/if}
				{:else if list.enabled}
					<EmptyState title={m.no_data()} description={m.dash_approvals_empty_desc()} />
				{/if}
				{#if list && !list.enabled}
					<p role="status" class="p-4 text-[0.8125rem] bb-muted">{m.approvals_disabled()}</p>
				{/if}
			</section>

			{#if selected === null}
				<section class="bb-panel hidden lg:block">
					<EmptyState
						icon="check-circle"
						title={m.dash_approvals_select_title()}
						description={m.dash_approvals_select_desc()}
					/>
				</section>
			{:else}
				<section class="bb-panel" aria-labelledby="approval-review-title">
					<div class="bb-panel-head">
						<h2 id="approval-review-title" class="bb-panel-title">{m.approvals_review()}</h2>
						<a class="btn btn-ghost btn-xs" href={listHref}
							><Icon name="x" class="size-3.5" />{m.approvals_back()}</a
						>
					</div>
					{#if notice}
						<p
							role="alert"
							class="flex items-start gap-1.5 border-b border-base-300 px-4 py-2.5 text-[0.8125rem] text-warning"
						>
							<Icon name="alert" class="mt-0.5 size-4 shrink-0" />
							<span class="min-w-0"
								>{noticeText(notice)}
								{#if notice.kind === 'blocked' && (notice.key === 'kill_switch' || notice.key === 'principal_paused')}
									<a class="link link-primary ml-1" href={localizeHref('/dash/ai/safety')}
										>{m.ais_ap_open_safety()}</a
									>
								{/if}
							</span>
						</p>
					{/if}
					{#if !isApprovalID(selected)}
						<EmptyState tone="error" title={m.approvals_bad_id()}>
							<a class="btn btn-sm" href={listHref}>{m.approvals_back()}</a>
						</EmptyState>
					{:else if currentDetail}
						{@const item = currentDetail}
						{@const daily = approvalDailyUsage(item.daily_used, item.daily_limit)}
						{@const entry = item.preview.parameters.entry as
							{ side: string; cost: number; limit: number; stop_loss: number } | null | undefined}
						{@const job = item.preview.parameters.job as
							{ pair: string; strategy: string; tf: string } | null | undefined}
						<div class="space-y-3 p-4">
							<div class="flex flex-wrap items-center gap-2">
								<span class="wrap-anywhere text-sm font-semibold"
									>{actions[item.action]?.() ?? item.action}</span
								>
								{@render statusBadge(item.status)}
								{#if item.status === 'unknown'}<span
										class="badge badge-warning badge-sm whitespace-nowrap"
										>{m.ais_needs_verify()}</span
									>{/if}
								{#if item.status === 'pending'}<span
										class="text-xs tabular-nums {item.expires_at_ms - now < 30_000
											? 'text-error'
											: 'bb-muted'}">{leftText(item.expires_at_ms)}</span
									>{/if}
								{#if list?.real_account}<span
										class="badge badge-soft badge-sm whitespace-nowrap"
										title={m.ais_real_usage()}>{m.ais_real_tag()}</span
									>{/if}
							</div>
							{#if item.key}<ClientKeyNotice key={item.key} />{/if}
						</div>
						<div class="border-t border-base-300 p-4 text-[0.8125rem]">
							<h3 class="text-sm font-semibold">{m.approvals_preview()}</h3>
							{#if item.action === 'force_enter' && entry}
								<h4 class="mt-3 mb-1 text-xs bb-subtle">{m.ux7_ap_entry()}</h4>
								<dl class="bb-dl">
									{#if job}
										<dt>{m.pair()}</dt>
										<dd class="wrap-anywhere">{job.pair} · {job.tf} · {job.strategy}</dd>
									{/if}
									<dt>{m.ux7_ap_side()}</dt>
									<dd class="font-semibold">
										{entry.side === 'long'
											? m.ux7_ap_long()
											: entry.side === 'short'
												? m.ux7_ap_short()
												: entry.side}
									</dd>
									<dt>{m.ux7_ap_cost()}</dt>
									<dd class="tabular-nums">{fmtAmount(entry.cost, 8, 0, String(entry.cost))}</dd>
									<dt>{m.ux7_ap_limit()}</dt>
									<dd class="tabular-nums">
										{entry.limit > 0 ? String(entry.limit) : m.ux7_ap_market()}
									</dd>
									<dt>{m.ux7_ap_stop()}</dt>
									<dd class="tabular-nums">
										{entry.stop_loss > 0 ? String(entry.stop_loss) : m.ux7_ap_no_stop()}
									</dd>
								</dl>
							{/if}
							<h4 class="mt-3 mb-1 text-xs bb-subtle">{m.approvals_parameters()}</h4>
							<pre class="bb-json">{JSON.stringify(item.preview.parameters, null, 2)}</pre>
							<h4 class="mt-3 mb-1 text-xs bb-subtle">{m.approvals_notional()}</h4>
							<ul class="flex flex-wrap gap-x-4 gap-y-1 tabular-nums">
								{#each Object.entries(item.preview.notional ?? {}) as [currency, amount] (currency)}
									<li class="wrap-anywhere">
										<span class="font-medium">{fmtAmount(amount, 8, 0, String(amount))}</span>
										{currency}
									</li>
								{:else}
									<li class="bb-subtle">-</li>
								{/each}
							</ul>
							<h4 class="mt-3 mb-1 text-xs bb-subtle">{m.approvals_targets()}</h4>
							{#if item.preview.targets?.length}
								{@const showUntil =
									item.action === 'pause_entries' || item.action === 'resume_entries'}
								<div class="bb-scroll-x -mx-4 max-h-80 overflow-auto">
									<table class="table table-sm table-pin-rows">
										<thead>
											<tr>
												<th>{m.order_id()}</th><th>{m.pair()}</th><th>{m.strategy()}</th><th
													>{m.timeframe()}</th
												>
												<th class="num">{m.approvals_notional()}</th>
												{#if showUntil}<th>{m.approvals_entry_until()}</th>{/if}
											</tr>
										</thead>
										<tbody>
											{#each item.preview.targets as target, i (i)}
												<tr>
													<td class="wrap-anywhere">{target.order_id ?? '-'}</td>
													<td class="whitespace-nowrap">{target.pair || '-'}</td>
													<td class="max-w-40 truncate sm:max-w-56" title={target.strategy}
														>{target.strategy || '-'}</td
													>
													<td>{target.timeframe || '-'}</td>
													<td class="num"
														>{target.notional === undefined
															? '-'
															: `${fmtAmount(target.notional, 8, 0, String(target.notional))} ${target.currency ?? ''}`}</td
													>
													{#if showUntil}
														<td class="whitespace-nowrap"
															>{target.state && /^\d+$/.test(target.state)
																? entryPauseTime(Number(target.state))
																: '-'}</td
														>
													{/if}
												</tr>
											{/each}
										</tbody>
									</table>
								</div>
							{:else}
								<p class="bb-subtle">-</p>
							{/if}
						</div>

						<div class="space-y-3 border-t border-base-300 p-4">
							<div class="bb-dl-cols">
								<dl class="bb-dl">
									{@render field(m.approvals_id(), item.id)}
									{@render field(m.approvals_node(), item.node)}
									{@render field(m.account(), item.account)}
									{@render field(m.approvals_applicant(), item.applicant)}
									{@render field(m.approvals_approver(), item.approver)}
									{@render field(
										m.approvals_reason(),
										item.reason || item.reason_code
											? reasonCodeText(item.reason_code, item.reason)
											: undefined
									)}
								</dl>
								<dl class="bb-dl" title={$displayTimezone}>
									{@render field(m.approvals_created(), time(item.created_at_ms))}
									{@render field(m.approvals_expires(), time(item.expires_at_ms))}
									{@render field(
										m.approvals_approved_at(),
										item.approved_at_ms ? time(item.approved_at_ms) : undefined
									)}
									{@render field(
										m.approvals_dispatched_at(),
										item.dispatched_at_ms ? time(item.dispatched_at_ms) : undefined
									)}
									{@render field(
										m.approvals_completed_at(),
										item.completed_at_ms ? time(item.completed_at_ms) : undefined
									)}
								</dl>
							</div>
							<dl class="bb-dl mt-2">
								{#if daily && (daily.amounts.length || daily.calls)}
									<dt>{m.ais_daily_used()}</dt>
									<dd class="num text-left">
										{#each daily.amounts as use (use.currency)}
											<span class="block {use.near ? 'text-warning' : ''}"
												>{fmtAmount(use.used, 8, 0, String(use.used))} / {fmtAmount(
													use.limit,
													8,
													0,
													String(use.limit)
												)}
												{use.currency}<span class="bb-subtle">
													· {m.ais_daily_left({
														n: fmtAmount(use.remaining, 8, 0, String(use.remaining))
													})}</span
												></span
											>
										{/each}
										{#if daily.calls}<span class="block {daily.calls.near ? 'text-warning' : ''}"
												>{m.ais_daily_times({
													used: daily.calls.used,
													limit: daily.calls.limit
												})}<span class="bb-subtle">
													· {m.ais_daily_left({ n: daily.calls.remaining })}</span
												></span
											>{/if}
										{#if item.rule_ref}<span class="block text-xs bb-subtle"
												>{m.ais_daily_rule({ ref: item.rule_ref })}</span
											>{/if}
									</dd>
								{/if}
							</dl>
						</div>

						{#if item.result || item.evidence?.length || item.status === 'unknown' || item.status === 'dispatching'}
							<div class="border-t border-base-300 p-4 text-[0.8125rem]">
								<h3 class="mb-2 text-sm font-semibold">{m.approvals_result()}</h3>
								{#if item.status === 'dispatching'}
									<p role="status" class="mb-2 bb-muted">{m.approvals_dispatching_help()}</p>
								{:else if item.status === 'unknown'}
									<Notice tone="warn" compact class="mb-2" title={m.ais_unknown_banner()}>
										<p>{m.approvals_unknown_help()}</p>
										{#if canVerify || !list?.can_verify || user === item.applicant}
											<details class="mt-1">
												<summary class="cursor-pointer select-none font-medium"
													>{m.approvals_verify_how()}</summary
												>
												<p class="mt-1 bb-muted">
													{canVerify ? m.ais_unknown_how() : m.ais_unknown_who()}
												</p>
											</details>
										{/if}
									</Notice>
								{/if}
								{#if item.result}
									<dl class="bb-dl">
										{@render field(
											m.approvals_submitted(),
											typeof item.result.submitted === 'boolean'
												? item.result.submitted
													? m.approvals_yes()
													: m.approvals_no()
												: item.result.submitted
										)}
										{@render field(m.approvals_close_count(), item.result.close_count)}
										{@render field(m.approvals_failed_count(), item.result.failed_count)}
										{@render field(
											m.approvals_entry_until(),
											item.result.entry_until_ms === undefined
												? item.action === 'resume_entries' && item.status === 'succeeded'
													? entryPauseTime(0)
													: undefined
												: entryPauseTime(item.result.entry_until_ms)
										)}
									</dl>
									{#if item.result.targets?.length}
										<h4 class="mt-3 mb-1 text-xs bb-subtle">{m.approvals_targets()}</h4>
										<div class="bb-scroll-x -mx-4 max-h-80 overflow-auto">
											<table class="table table-sm table-pin-rows">
												<thead
													><tr
														><th>{m.order_id()}</th><th>{m.pair()}</th><th>{m.strategy()}</th><th
															>{m.status()}</th
														></tr
													></thead
												>
												<tbody>
													{#each item.result.targets as target, i (i)}
														<tr>
															<td class="wrap-anywhere">{target.order_id ?? '-'}</td>
															<td class="whitespace-nowrap">{target.pair || '-'}</td>
															<td class="max-w-40 truncate sm:max-w-56" title={target.strategy}
																>{target.strategy || '-'}</td
															>
															<td>{@render hubBadge(target.status)}</td>
														</tr>
													{/each}
												</tbody>
											</table>
										</div>
									{/if}
								{/if}
								{#if item.evidence?.length}
									<h4 class="mt-3 mb-1 text-xs bb-subtle">{m.approvals_hub_evidence()}</h4>
									<div class="bb-scroll-x -mx-4 max-h-80 overflow-auto">
										<table class="table table-sm table-pin-rows">
											<thead
												><tr
													><th>{m.approvals_command_id()}</th><th>{m.order_id()}</th><th
														>{m.status()}</th
													></tr
												></thead
											>
											<tbody>
												{#each item.evidence as evidence (evidence.command_id)}
													<tr>
														<td class="max-w-72 font-mono text-xs wrap-anywhere"
															>{evidence.command_id}</td
														>
														<td class="wrap-anywhere">{evidence.order_id ?? '-'}</td>
														<td>{@render hubBadge(evidence.status)}</td>
													</tr>
												{/each}
											</tbody>
										</table>
									</div>
								{/if}
							</div>
						{/if}

						{#if item.reconciliation}
							{@const reconciliation = item.reconciliation}
							<div class="border-t border-base-300 p-4 text-[0.8125rem]">
								<h3 class="mb-2 text-sm font-semibold">{m.approvals_reconciliation()}</h3>
								<dl class="bb-dl">
									{#if reconciliationConclusions[reconciliation.conclusion]}
										<dt>{m.approvals_reconciliation_conclusion()}</dt>
										<dd>
											<span
												class="badge badge-soft badge-sm {conclusionTone(
													reconciliation.conclusion
												)}">{reconciliationConclusions[reconciliation.conclusion]()}</span
											>
										</dd>
									{/if}
									{@render field(
										m.approvals_reconciliation_source(),
										reconciliationSources[reconciliation.source]?.()
									)}
									{@render field(
										m.approvals_reconciliation_checked_at(),
										time(reconciliation.checked_at_ms)
									)}
									{@render field(
										m.approvals_reconciliation_verified_by(),
										reconciliation.verified_by
									)}
									{@render field(
										m.approvals_reconciliation_verified_at(),
										reconciliation.verified_at_ms ? time(reconciliation.verified_at_ms) : undefined
									)}
								</dl>
							</div>
						{/if}

						{#if canReject || canVerify || (busy && pendingDecision?.decision === 'verify') || (item.status === 'pending' && list?.enabled && (user === item.applicant || !list.can_approve))}
							<!-- 小屏不吸附，紧跟详情内容，避免盖住影响预览 -->
							<div
								class="rounded-b-md border-t border-base-300 bg-base-100 p-4 md:sticky md:bottom-0 md:z-10"
							>
								{#if busy && pendingDecision?.decision === 'verify'}
									<p role="status" class="mb-2 flex items-center gap-2 text-[0.8125rem] bb-muted">
										<span class="loading loading-spinner loading-xs" aria-hidden="true"
										></span>{m.approvals_verifying()}
									</p>
								{/if}
								{#if canReject && !password && !busy}
									<p class="mb-2 text-xs bb-muted">{m.ux7_ap_password_hint()}</p>
								{/if}
								{#if canReject || canVerify}
									<form
										class="flex flex-wrap items-end justify-between gap-x-4 gap-y-3"
										onsubmit={(event) => event.preventDefault()}
									>
										<label
											class="flex min-w-0 flex-1 flex-col gap-1 text-sm sm:max-w-xs"
											for="approval-password"
										>
											<span class="bb-muted">{m.approvals_password({ user })}</span>
											<input
												id="approval-password"
												type="password"
												autocomplete="current-password"
												required
												class="input input-sm w-full"
												bind:value={password}
												disabled={busy || refreshing}
											/>
										</label>
										<div class="flex flex-wrap justify-end gap-2">
											{#if canVerify}
												<button
													type="button"
													class="btn btn-sm"
													disabled={!password || busy || refreshing}
													onclick={() => decide('verify')}>{m.approvals_verify()}</button
												>
											{/if}
											{#if canReject}
												<button
													type="button"
													class="btn btn-sm btn-outline btn-error"
													disabled={!password || busy || refreshing}
													onclick={() => decide('reject')}>{m.approvals_reject()}</button
												>
											{/if}
											{#if canDecide}
												<button
													type="button"
													class="btn btn-sm btn-primary"
													disabled={!password || busy || refreshing}
													onclick={() => decide('approve')}>{m.approvals_approve()}</button
												>
											{/if}
										</div>
									</form>
								{:else if item.status === 'pending' && list?.enabled}
									{@const why =
										user === item.applicant ? m.approvals_self() : m.approvals_admin_required()}
									<div
										class="flex flex-wrap items-center justify-between gap-x-4 gap-y-2"
										role="status"
									>
										<span
											class="badge badge-soft badge-warning badge-sm h-auto py-1 whitespace-normal"
											>{why}</span
										>
										<div class="flex gap-2">
											<button
												type="button"
												class="btn btn-sm btn-outline btn-error"
												disabled
												title={why}>{m.approvals_reject()}</button
											>
											<button type="button" class="btn btn-sm btn-primary" disabled title={why}
												>{m.approvals_approve()}</button
											>
										</div>
									</div>
								{/if}
							</div>
						{/if}
					{:else if detailCode !== undefined}
						<EmptyState
							tone="error"
							title={detailCode === 404 ? m.approvals_not_found() : m.approvals_detail_error()}
						>
							{#if detailCode !== 404}
								<button
									type="button"
									class="btn btn-sm"
									onclick={refresh}
									disabled={!ready || busy || refreshing}>{m.refresh()}</button
								>
							{/if}
							<a class="btn btn-sm btn-ghost" href={listHref}>{m.approvals_back()}</a>
						</EmptyState>
					{:else}
						<div class="space-y-2.5 p-4" role="status" aria-label={m.loading()}>
							<div class="skeleton h-4 w-40"></div>
							<div class="skeleton h-4 w-64 max-w-full"></div>
							<div class="skeleton h-4 w-56 max-w-full"></div>
							<div class="skeleton h-4 w-48 max-w-full"></div>
						</div>
					{/if}
				</section>
			{/if}
		</div>
	{/if}
</div>
