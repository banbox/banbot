<script lang="ts">
	import ClientKeyNotice from '$lib/dash/ClientKeyNotice.svelte';
	import ScriptSource from '$lib/dash/ScriptSource.svelte';
	import { escapeCancels, noEnterSubmit } from '$lib/ui/a11y';
	import { onMount, tick } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, EmptyState, Kpi, Notice, Tip } from '$lib/ui';
	import { localizeHref, getLocale } from '$lib/paraglide/runtime';
	import * as m from '$lib/paraglide/messages';
	import { acc } from '$lib/dash/store';
	import { site } from '$lib/stores/site';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { fmtAmount } from '$lib/common';
	import { dashboardUser } from '$lib/dash/request-account';
	import { getExecutionStatus } from '$lib/dash/events';
	import { approvalList, refreshApprovals } from '$lib/dash/approvals';
	import {
		killSwitch,
		refreshKillSwitch,
		postKillSwitch,
		getPreAuth,
		createPreAuth,
		revokePreAuth,
		resumeScriptTrading,
		getScriptProposals,
		approveScriptProposal,
		rejectScriptProposal,
		listScriptChoices,
		getApprovalRules,
		type PreAuthList,
		type ScriptProposalList,
		type ScriptProposal,
		type ScriptChoice
	} from '$lib/dash/ai-safety';
	import {
		usageRatio,
		usageNearLimit,
		durationParts,
		remainingMs,
		killErrorKey,
		scriptDecisionKey,
		ruleCreateErrorKey,
		validateRuleForm,
		buildRuleBody,
		restatement,
		ruleRestatement,
		ruleStatus,
		visibleText,
		mergeTodos,
		realAccountState,
		approvalRuleStatus,
		ruleValidity,
		amountUses,
		limitUse,
		MAX_VALID_HOURS,
		type ApprovalRule,
		type ApprovalRulesView,
		type LimitUse,
		type RuleForm,
		type Restatement,
		type Todo
	} from '$lib/dash/ai-safety-logic';

	const ready = $derived($site.apiReady && !!$acc.token && !!$acc.account);
	const session = $derived(JSON.stringify([$acc.url, $acc.account, $acc.token]));
	const user = $derived(dashboardUser($acc.token));
	const view = $derived($killSwitch?.data);
	const realState = $derived(realAccountState(view));
	const isAdmin = $derived(view?.can_reset === true);
	const canWrite = $derived(view?.can_trip === true);
	const docsHref = $derived(`https://docs.banbot.site/${getLocale()}/advanced/ai_operate`);

	let now = $state(Date.now());
	let currency = $state('');
	let pre = $state.raw<{ code: number; data?: PreAuthList }>();
	let proposals = $state.raw<{ code: number; data?: ScriptProposalList }>();
	let limitRules = $state.raw<{ code: number; data?: ApprovalRulesView }>();
	let loadingAll = $state(false);
	let guideOpen = $state(false);
	let guideEl = $state<HTMLDetailsElement>();

	const orders = $derived($approvalList?.data?.items ?? []);
	const todos = $derived(mergeTodos(orders, proposals?.data?.items ?? [], user, now));
	const todoOpen = $derived(todos.filter((t) => !t.expired).length);

	function focusMe(node: HTMLElement) {
		node.focus();
	}
	const time = (ms: number) => fmtTime(ms, $displayTimezone);
	const amount = (value: number) => fmtAmount(value, 8, 0, String(value));

	function duration(ms: number) {
		const labels = { d: m.ais_unit_d, h: m.ais_unit_h, m: m.ais_unit_m, s: m.ais_unit_s };
		return durationParts(ms)
			.map(([unit, value]) => labels[unit]({ n: value }))
			.join(' ');
	}

	async function loadAll() {
		if (!ready) return;
		const active = session;
		loadingAll = true;
		const [, , p, s, status, lr] = await Promise.all([
			refreshKillSwitch(),
			refreshApprovals(),
			getPreAuth(),
			getScriptProposals(),
			getExecutionStatus(),
			getApprovalRules()
		]);
		if (active !== session) return;
		pre = p;
		proposals = s;
		limitRules = lr;
		currency = status?.currency ?? '';
		loadingAll = false;
	}

	onMount(() => {
		const timer = window.setInterval(() => {
			now = Date.now();
		}, 1000);
		return () => window.clearInterval(timer);
	});

	$effect(() => {
		void session;
		if (ready) void loadAll();
		return () => {
			pre = undefined;
			proposals = undefined;
			limitRules = undefined;
		};
	});

	// ---- emergency stop ----------------------------------------------------------------------
	let tripOpen = $state(false);
	let tripReason = $state('');
	let tripBusy = $state(false);
	let tripError = $state('');
	let resetOpen = $state(false);
	let resetPassword = $state('');
	let resetBusy = $state(false);
	let resetError = $state('');
	let resetNote = $state(false);

	const killErrors = $derived<Record<string, string>>({
		password: m.ais_err_password(),
		blocked: m.ais_err_blocked(),
		forbidden: m.ais_err_forbidden(),
		missing: m.ais_err_missing_password(),
		busy: m.ais_err_busy(),
		network: m.ais_err_network(),
		other: m.ais_err_other()
	});

	let stopButton = $state<HTMLButtonElement>();
	let resumeButton = $state<HTMLButtonElement>();

	async function cancelTrip() {
		if (tripBusy) return;
		tripOpen = false;
		tripError = '';
		await tick();
		stopButton?.focus();
	}

	async function cancelReset() {
		if (resetBusy) return;
		resetOpen = false;
		resetPassword = '';
		resetError = '';
		await tick();
		resumeButton?.focus();
	}

	/** the form and its button go away with the state change: hand focus to the opposite control */
	async function focusIfLost(target: () => HTMLElement | undefined) {
		await tick();
		if (document.activeElement === document.body) target()?.focus();
	}

	async function trip() {
		if (tripBusy) return;
		tripBusy = true;
		tripError = '';
		const r = await postKillSwitch('trip', { reason: tripReason.trim() });
		tripBusy = false;
		if (r.code === 200) {
			tripOpen = false;
			tripReason = '';
			resetNote = false;
			await focusIfLost(() => resumeButton);
		} else {
			tripError = killErrors[killErrorKey(r.code)];
		}
	}

	async function reset() {
		if (resetBusy || !resetPassword) return;
		resetBusy = true;
		resetError = '';
		const password = resetPassword;
		resetPassword = '';
		const r = await postKillSwitch('reset', { password });
		resetBusy = false;
		if (r.code === 200) {
			resetOpen = false;
			resetNote = true;
			await focusIfLost(() => stopButton);
			void loadAll();
		} else {
			resetError = killErrors[killErrorKey(r.code)];
		}
	}

	function killReason(reason: string) {
		if (!reason || reason === 'manual') return m.ais_reason_manual();
		if (reason === 'approvals_blocked') return m.ais_reason_blocked();
		return reason;
	}
	const killBy = (by: string) => (by === 'system' ? m.ais_by_system() : by);

	// ---- to-do list --------------------------------------------------------------------------
	const orderActions: Record<string, () => string> = {
		close_order: m.approvals_action_close,
		close_all_orders: m.approvals_action_close_all,
		force_enter: m.approvals_action_enter,
		set_job_params: m.approvals_action_params,
		enable_job: m.approvals_action_enable_job,
		disable_job: m.approvals_action_disable_job,
		script_preauth: m.approvals_action_script_preauth,
		script_change: m.approvals_action_script_change,
		pause_entries: m.approvals_action_pause,
		resume_entries: m.approvals_action_resume
	};
	const scriptKinds: Record<string, () => string> = {
		preauth: m.ais_kind_preauth,
		activate: m.ais_kind_activate,
		rollback: m.ais_kind_rollback,
		disable: m.ais_kind_disable
	};
	const capabilityLabels: Record<string, () => string> = {
		trade: m.sm_tag_trade,
		net: m.sm_tag_net,
		notify: m.sm_tag_notify,
		'data.read': m.sm_tag_data_read,
		query: m.sm_tag_query,
		ui: m.sm_tag_ui,
		kv: m.sm_tag_kv
	};
	const capabilityName = (cap: string) => capabilityLabels[cap]?.() ?? cap;
	const scriptKindHelp: Record<string, () => string> = {
		activate: m.ais_kind_activate_help,
		rollback: m.ais_kind_rollback_help,
		disable: m.ais_kind_disable_help
	};

	function todoTitle(todo: Todo) {
		return todo.source === 'order'
			? (orderActions[todo.item.action]?.() ?? todo.item.action)
			: (scriptKinds[todo.item.kind]?.() ?? todo.item.kind);
	}
	function todoSub(todo: Todo) {
		if (todo.source === 'order') return todo.item.account;
		return todo.item.hash
			? `${todo.item.script} · ${todo.item.hash.slice(0, 8)}`
			: todo.item.script;
	}
	function todoAmount(todo: Todo) {
		if (todo.source === 'order') {
			const entries = Object.entries(todo.item.preview?.notional ?? {});
			return entries.length
				? entries.map(([cur, value]) => `${amount(value)} ${cur}`).join(', ')
				: '';
		}
		const rule = (todo.item as ScriptProposal).rule;
		return rule && rule.max_cost > 0
			? m.ais_amount_per_order({ n: amount(rule.max_cost), cur: currency ? ' ' + currency : '' })
			: '';
	}

	let openScript = $state<string>();
	let scriptPassword = $state('');
	let scriptBusy = $state('');
	let scriptNotice = $state<{ id: string; text: string }>();

	const scriptErrors = $derived<Record<string, string>>({
		password: m.ais_err_password(),
		forbidden: m.ais_err_script_forbidden(),
		gone: m.ais_err_script_gone(),
		changed: m.ais_err_script_changed(),
		busy: m.ais_err_busy(),
		network: m.ais_err_network(),
		other: m.ais_err_other()
	});

	function toggleScript(id: string) {
		openScript = openScript === id ? undefined : id;
		scriptPassword = '';
		scriptNotice = undefined;
	}

	async function decideScript(id: string, approve: boolean) {
		if (scriptBusy || (approve && !scriptPassword)) return;
		scriptBusy = id;
		scriptNotice = undefined;
		const password = scriptPassword;
		scriptPassword = '';
		const r = approve ? await approveScriptProposal(id, password) : await rejectScriptProposal(id);
		scriptBusy = '';
		if (r.code === 200) {
			openScript = undefined;
			await loadAll();
		} else {
			scriptNotice = { id, text: scriptErrors[scriptDecisionKey(r.code)] };
			if (r.code === 404 || r.code === 409 || r.code === 423) void loadAll();
		}
	}

	// ---- limit rules (read-only) -------------------------------------------------------------
	const ruleList = $derived(limitRules?.data?.rules ?? []);
	const ruleNow = $derived(ruleList.filter((r) => approvalRuleStatus(r, now) === 'active').length);
	// Rules bind AI write requests on paper accounts too, so list them whenever they exist.
	const rulesApply = $derived(!!limitRules?.data?.real_account || ruleList.length > 0);
	let openRules = $state<Record<string, boolean>>({});
	const ruleStates = $derived<Record<string, () => string>>({
		active: m.ais_rule_active,
		not_started: m.ais_rstate_not_started,
		expired: m.approvals_expired
	});

	function validityText(rule: ApprovalRule) {
		const v = ruleValidity(rule, now);
		if (v.kind === 'ends') return m.ais_valid_left({ t: duration(v.ms) || '-' });
		if (v.kind === 'starts') return m.ais_valid_starts({ t: duration(v.ms) || '-' });
		return v.kind === 'ended' ? m.ais_valid_ended() : m.ais_valid_open();
	}
	const spanText = (seconds: number) => duration(seconds * 1000) || '-';
	const joinList = (items: string[] | null | undefined) =>
		items?.length ? items.join(', ') : m.ais_rd_none();
	const actionList = (items: string[]) =>
		items.length ? items.map((a) => orderActions[a]?.() ?? a).join(', ') : m.ais_rd_none();
	const paramList = (params: ApprovalRule['allow_params']) =>
		params
			? Object.entries(params)
					.map(([name, r]) => `${name} ${r?.min ?? '-'}~${r?.max ?? '-'}`)
					.join(', ')
			: m.ais_rd_all_params();

	// ---- pre-authorization -------------------------------------------------------------------
	const readOnly = $derived(realState !== 'on');
	const rules = $derived(pre?.data?.items ?? []);
	const activeRules = $derived(rules.filter((r) => ruleStatus(r, now) === 'active').length);

	let formOpen = $state(false);
	let choices = $state.raw<ScriptChoice[]>([]);
	let choicesState = $state<'idle' | 'loading' | 'error'>('idle');
	let form = $state<RuleForm>(emptyForm());
	let formPassword = $state('');
	let formBusy = $state(false);
	let formError = $state('');

	function emptyForm(): RuleForm {
		return {
			script: '',
			hash: '',
			symbols: '',
			maxCost: null,
			dailyNotional: null,
			dailyCount: null,
			reduceOnly: false,
			validHours: 24
		};
	}

	const chosen = $derived(choices.find((c) => c.name === form.script));
	const formErrors = $derived(validateRuleForm(form));
	const sentence = $derived(restatement(form));
	const validOptions = [
		[1, m.ais_valid_1h],
		[24, m.ais_valid_1d],
		[72, m.ais_valid_3d],
		[168, m.ais_valid_7d]
	] as const;

	async function openForm() {
		formOpen = true;
		formError = '';
		formPassword = '';
		form = emptyForm();
		choicesState = 'loading';
		const r = await listScriptChoices();
		choices = r.items;
		choicesState = r.code === 200 ? 'idle' : 'error';
	}

	function pickScript(name: string) {
		form.script = name;
		form.hash = choices.find((c) => c.name === name)?.hash ?? '';
	}

	const createErrors = $derived<Record<string, string>>({
		password: m.ais_err_password(),
		forbidden: m.ais_err_forbidden(),
		script_changed: m.ais_err_script_hash(),
		dry_run: m.ais_err_dry_run(),
		unavailable: m.ais_err_unavailable(),
		invalid: m.ais_err_rule_invalid(),
		other: m.ais_err_other()
	});

	async function submitRule() {
		if (formBusy || formErrors.length || !formPassword) return;
		formBusy = true;
		formError = '';
		const password = formPassword;
		formPassword = '';
		const r = await createPreAuth(buildRuleBody(form, password));
		formBusy = false;
		if (r.code === 200) {
			formOpen = false;
			await loadAll();
		} else {
			formError = createErrors[ruleCreateErrorKey(r.code, r.msg)];
		}
	}

	let revokeId = $state('');
	let revokeBusy = $state(false);
	let revokeError = $state('');

	async function revoke(id: string) {
		if (revokeBusy) return;
		revokeBusy = true;
		revokeError = '';
		const r = await revokePreAuth(id);
		revokeBusy = false;
		if (r.code === 200) {
			revokeId = '';
			await loadAll();
		} else {
			revokeError = r.code === 403 ? m.ais_err_forbidden() : m.ais_err_other();
		}
	}

	let resumeOpen = $state(false);
	let resumePassword = $state('');
	let resumeBusy = $state(false);
	let resumeError = $state('');
	let scriptResumeButton = $state<HTMLButtonElement>();

	async function cancelScriptResume() {
		if (resumeBusy) return;
		resumeOpen = false;
		resumePassword = '';
		resumeError = '';
		await tick();
		scriptResumeButton?.focus();
	}

	async function resumeScripts() {
		if (resumeBusy || !resumePassword) return;
		resumeBusy = true;
		resumeError = '';
		const password = resumePassword;
		resumePassword = '';
		const r = await resumeScriptTrading(password);
		resumeBusy = false;
		if (r.code === 200) {
			resumeOpen = false;
			await loadAll();
		} else {
			resumeError = r.code === 409 ? m.ais_err_resume_conflict() : killErrors[killErrorKey(r.code)];
		}
	}

	// 真实账户未开启时，开启指南默认展开
	let guideSeen = false;
	$effect(() => {
		if (realState === 'off' && !guideSeen) {
			guideSeen = true;
			guideOpen = true;
		}
	});

	function openGuide() {
		guideOpen = true;
		queueMicrotask(() => guideEl?.scrollIntoView({ behavior: 'smooth', block: 'start' }));
	}

	const approvalHref = (id: string) => localizeHref('/dash/approvals?id=' + id);

	// Whitespace literals kept in script so the template does not need string-literal mustaches.
	const DOT_SEP = ' · ';
	const SPACE = ' ';
</script>

{#snippet restated(r: Restatement)}
	{@const cur = currency ? ' ' + currency : ''}
	{#if r.reduceOnly}
		{m.ais_restate_reduce({
			script: r.script,
			symbols: r.symbols,
			days:
				r.validUnit === 'day'
					? m.ais_unit_d({ n: r.validValue })
					: m.ais_unit_h({ n: r.validValue })
		})}
	{:else}
		{m.ais_restate({
			script: r.script,
			symbols: r.symbols,
			max: amount(r.maxCost) + cur,
			daily: amount(r.dailyNotional) + cur,
			count: r.dailyCount,
			span:
				r.validUnit === 'day'
					? m.ais_unit_d({ n: r.validValue })
					: m.ais_unit_h({ n: r.validValue })
		})}
	{/if}
	{#if r.carrier}
		<span>{m.ais_restate_carrier({ carrier: r.carrier })}</span>
	{:else}
		<span class="font-semibold text-error">{m.ais_restate_any_carrier()}</span>
	{/if}
{/snippet}

{#snippet useBar(use: LimitUse, label: string)}
	<div class="flex min-w-28 flex-col items-end gap-1">
		<span class="num whitespace-nowrap text-[0.8125rem]"
			>{amount(use.used)}<span class="bb-subtle"
				>&nbsp;/&nbsp;{amount(use.limit)}{use.currency ? ' ' + use.currency : ''}</span
			></span
		>
		<progress
			class="progress h-1.5 w-full {use.near ? 'progress-warning' : 'progress-primary'}"
			value={use.ratio}
			max="1"
			aria-label={label}
		></progress>
		<span class="num whitespace-nowrap text-xs {use.near ? 'text-warning' : 'bb-subtle'}">
			{use.over ? m.ais_use_full() : m.ais_use_left({ n: amount(use.remaining) })}
		</span>
	</div>
{/snippet}

{#snippet callsBar(use: LimitUse, label: string)}
	<div class="flex min-w-24 flex-col items-end gap-1">
		<span class="num whitespace-nowrap text-[0.8125rem]"
			>{use.used}<span class="bb-subtle">&nbsp;/&nbsp;{use.limit}</span></span
		>
		<progress
			class="progress h-1.5 w-full {use.near ? 'progress-warning' : 'progress-primary'}"
			value={use.ratio}
			max="1"
			aria-label={label}
		></progress>
		<span class="num whitespace-nowrap text-xs {use.near ? 'text-warning' : 'bb-subtle'}">
			{use.over ? m.ais_use_full() : m.ais_use_left({ n: m.ais_use_times({ n: use.remaining }) })}
		</span>
	</div>
{/snippet}

{#snippet meter(used: number, max: number, label: string)}
	<div class="flex min-w-24 flex-col items-end gap-1">
		<span class="num whitespace-nowrap text-[0.8125rem]"
			>{amount(used)}<span class="bb-subtle">&nbsp;/&nbsp;{amount(max)}</span></span
		>
		<progress
			class="progress h-1.5 w-full {usageNearLimit(used, max)
				? 'progress-warning'
				: 'progress-primary'}"
			value={usageRatio(used, max)}
			max="1"
			aria-label={label}
		></progress>
	</div>
{/snippet}

<div class="bb-page">
	<PageHeader title={m.ais_title()} description={m.ais_desc()}>
		{#snippet actions()}
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/ai')}>{m.ais_connect_link()}</a>
			<button type="button" class="btn btn-sm" onclick={loadAll} disabled={!ready || loadingAll}>
				{#if loadingAll}<span class="loading loading-spinner loading-xs" aria-hidden="true"
					></span>{:else}<Icon name="refresh" class="size-4" />{/if}
				{m.refresh()}
			</button>
		{/snippet}
	</PageHeader>

	{#if !ready && $site.apiReady}
		<EmptyState title={m.approvals_sign_in()}>
			<a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
		</EmptyState>
	{:else if !$killSwitch}
		<section class="bb-panel" role="status" aria-label={m.loading()}>
			<div class="bb-section space-y-2.5">
				<div class="skeleton h-4 w-56 max-w-full"></div>
				<div class="skeleton h-4 w-80 max-w-full"></div>
				<div class="skeleton h-4 w-64 max-w-full"></div>
			</div>
		</section>
	{:else if !view}
		<section class="bb-panel">
			<EmptyState
				tone="error"
				title={$killSwitch.code === 404 ? m.ais_unsupported() : m.ais_load_error()}
				description={$killSwitch.code === 404 ? m.ais_unsupported_desc() : undefined}
			>
				{#if $killSwitch.code !== 404}
					<button type="button" class="btn btn-sm" onclick={loadAll} disabled={loadingAll}
						>{m.refresh()}</button
					>
				{/if}
			</EmptyState>
		</section>
	{:else}
		<!-- 1. 状态条 -->
		<div class="bb-kpis" aria-label={m.ais_status_label()}>
			<Kpi
				compact
				label={m.ais_real_title()}
				value={realState === 'on'
					? m.ais_state_on()
					: realState === 'off'
						? m.ais_state_off()
						: m.ais_state_paper()}
				tone={realState === 'on' ? 'warn' : 'neutral'}
				hint={realState === 'on'
					? view.on
						? m.ais_real_on_paused()
						: m.ais_real_on_desc()
					: realState === 'off'
						? m.ais_real_off_desc()
						: m.ais_real_paper_desc()}
			/>
			<Kpi
				compact
				label={m.ais_kill_title()}
				value={view.on ? m.ais_kill_on() : m.ais_kill_off()}
				tone={view.on ? 'danger' : 'ok'}
				hint={view.on ? undefined : m.ais_kill_off_desc()}
			/>
			<Kpi label={m.ais_todo_title()} value={todoOpen} tone={todoOpen > 0 ? 'warn' : 'neutral'} />
			<Kpi label={m.ais_rules_title()} value={rulesApply ? ruleNow : null} />
			<Kpi label={m.ais_pre_title()} value={pre?.data ? activeRules : null} />
		</div>
		{#if view.on}
			<Notice tone="error" title={m.ais_kill_on()}>
				<p>
					{m.ais_kill_on_desc({
						by: killBy(view.by),
						at: view.at_ms ? time(view.at_ms) : '-',
						reason: killReason(view.reason)
					})}
				</p>
				<p class="bb-muted">{m.ais_kill_keeps()}</p>
			</Notice>
		{/if}
		{#if realState === 'off'}
			<Notice tone="warn" compact>
				{m.ais_real_off_desc()}
				{#snippet actions()}
					<button type="button" class="btn btn-xs" onclick={openGuide}
						>{m.ais_how_to_enable()}</button
					>
				{/snippet}
			</Notice>
		{/if}
		{#if view.block_marker}
			<Notice tone="warn" compact>{m.ais_block_marker()}</Notice>
		{/if}

		<!-- 2. 紧急停止 -->
		<section class="bb-panel" aria-labelledby="ais-kill-h">
			<div class="bb-panel-head">
				<h2 class="bb-panel-title" id="ais-kill-h">
					{m.ais_stop_title()}<Tip text={view.on ? m.ais_resume_desc() : m.ais_stop_desc()} />
				</h2>
				<div class="flex flex-wrap items-center gap-3">
					{#if !view.on && !tripOpen}
						{#if !canWrite}<span class="text-[0.8125rem] bb-subtle">{m.ais_need_operate()}</span
							>{/if}
						<button
							type="button"
							class="btn btn-error btn-sm bb-tap"
							bind:this={stopButton}
							disabled={!canWrite}
							onclick={() => {
								tripOpen = true;
								tripError = '';
							}}
						>
							<Icon name="pause" class="size-4" />{m.ais_stop_button()}
						</button>
					{:else if view.on && isAdmin && !resetOpen}
						<button
							type="button"
							class="btn btn-primary btn-sm"
							bind:this={resumeButton}
							onclick={() => {
								resetOpen = true;
								resetError = '';
							}}>{m.ais_resume_button()}</button
						>
					{/if}
				</div>
			</div>
			{#if (!view.on && (tripOpen || resetNote)) || (view.on && (!isAdmin || resetOpen))}
				<div class="bb-section">
					{#if !view.on}
						{#if resetNote}
							<p class="text-[0.8125rem]" role="status">{m.ais_reset_done()}</p>
						{/if}
						{#if tripOpen}
							<form
								class="mt-3 flex flex-col gap-3 border-t border-base-300 pt-3"
								use:escapeCancels={cancelTrip}
								onsubmit={(e) => {
									e.preventDefault();
									void trip();
								}}
							>
								<p class="text-[0.8125rem] font-semibold">{m.ais_stop_confirm()}</p>
								<label class="flex max-w-xl flex-col gap-1 text-sm" for="ais-trip-reason">
									<span class="bb-muted">{m.ais_stop_reason()}</span>
									<input
										id="ais-trip-reason"
										class="input input-sm w-full"
										maxlength="200"
										autocomplete="off"
										placeholder={m.ais_stop_reason_ph()}
										bind:value={tripReason}
										disabled={tripBusy}
										use:focusMe
										use:noEnterSubmit
									/>
								</label>
								{#if tripError}<p class="text-[0.8125rem] text-error" role="alert">
										{tripError}
									</p>{/if}
								<div class="flex flex-wrap gap-2">
									<button type="submit" class="btn btn-error bb-tap" disabled={tripBusy}>
										{#if tripBusy}<span
												class="loading loading-spinner loading-xs"
												aria-hidden="true"
											></span>{/if}{m.ais_stop_do()}
									</button>
									<button
										type="button"
										class="btn btn-ghost"
										disabled={tripBusy}
										onclick={cancelTrip}>{m.cancel()}</button
									>
								</div>
							</form>
						{/if}
					{:else if !isAdmin}
						<p class="text-[0.8125rem] font-semibold" role="status">{m.ais_resume_admin()}</p>
					{:else if resetOpen}
						<form
							class="mt-3 flex flex-col gap-3 border-t border-base-300 pt-3"
							use:escapeCancels={cancelReset}
							onsubmit={(e) => {
								e.preventDefault();
								void reset();
							}}
						>
							<label class="flex max-w-sm flex-col gap-1 text-sm" for="ais-reset-pw">
								<span class="bb-muted">{m.approvals_password({ user })}</span>
								<input
									id="ais-reset-pw"
									type="password"
									autocomplete="current-password"
									class="input input-sm w-full"
									bind:value={resetPassword}
									disabled={resetBusy}
									use:focusMe
								/>
							</label>
							{#if resetError}<p class="text-[0.8125rem] text-error" role="alert">
									{resetError}
								</p>{/if}
							<div class="flex flex-wrap gap-2">
								<button
									type="submit"
									class="btn btn-primary"
									disabled={!resetPassword || resetBusy}
								>
									{#if resetBusy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
										></span>{/if}{m.ais_resume_do()}
								</button>
								<button
									type="button"
									class="btn btn-ghost"
									disabled={resetBusy}
									onclick={cancelReset}>{m.cancel()}</button
								>
							</div>
						</form>
					{/if}
				</div>
			{/if}
		</section>

		<!-- 3. 待你批准 -->
		<section class="bb-panel" aria-labelledby="ais-todo-h">
			<div class="bb-panel-head">
				<h2 class="bb-panel-title" id="ais-todo-h">
					{m.ais_todo_title()}<span class="ml-2 font-normal tabular-nums bb-subtle">{todoOpen}</span
					>
				</h2>
				<a class="btn btn-ghost btn-xs" href={localizeHref('/dash/approvals')}>{m.ais_todo_all()}</a
				>
			</div>
			{#if !$approvalList || !proposals}
				<p role="status" class="flex items-center gap-2 p-4 text-[0.8125rem] bb-muted">
					<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
				</p>
			{:else if !$approvalList.data && proposals.code !== 200}
				<EmptyState tone="error" title={m.ais_todo_error()}>
					<button type="button" class="btn btn-sm" onclick={loadAll} disabled={loadingAll}
						>{m.refresh()}</button
					>
				</EmptyState>
			{:else if todos.length === 0}
				<EmptyState
					icon="check-circle"
					title={m.ais_todo_empty()}
					description={m.ais_todo_empty_desc()}
				/>
			{:else}
				<div class="ais-row ais-head" aria-hidden="true">
					<span>{m.ais_col_item()}</span><span class="text-right">{m.ais_col_amount()}</span>
					<span>{m.approvals_applicant()}</span><span class="text-right">{m.ais_col_left()}</span
					><span></span>
				</div>
				<ul class="divide-y divide-base-300 border-t border-base-300">
					{#each todos as todo (todo.id)}
						{@const opened = todo.source === 'script' && openScript === todo.id}
						<li class={todo.expired ? 'opacity-60' : ''}>
							<div class="ais-row">
								<div class="ais-item min-w-0">
									<p
										class="flex flex-wrap items-center gap-x-2 gap-y-1 text-[0.8125rem] font-medium"
									>
										<span class="wrap-anywhere">{todoTitle(todo)}</span>
										{#if todo.needsVerify}<span class="badge badge-warning badge-soft badge-sm"
												>{m.ais_needs_verify()}</span
											>{/if}
									</p>
									<p class="truncate text-xs bb-subtle" title={todoSub(todo)}>{todoSub(todo)}</p>
								</div>
								<div class="ais-meta">
									<p class="num text-[0.8125rem]">
										<span class="ais-cap">{m.ais_col_amount()}</span>{todoAmount(todo) || '-'}
									</p>
									<p class="wrap-anywhere text-[0.8125rem]">
										<span class="ais-cap">{m.approvals_applicant()}</span
										>{todo.applicant}{#if todo.self}<span class="bb-subtle">
												{m.ais_you()}</span
											>{/if}
									</p>
									<p class="num text-[0.8125rem]">
										<span class="ais-cap">{m.ais_col_left()}</span>
										{#if todo.needsVerify}-{:else if todo.expired}<span class="bb-subtle"
												>{m.approvals_expired()}</span
											>{:else}{duration(remainingMs(todo.expiresMs, now))}{/if}
									</p>
								</div>
								<div class="ais-act flex justify-end">
									{#if todo.source === 'order'}
										<a
											class="btn btn-sm {todo.expired ? 'btn-disabled' : ''}"
											href={approvalHref(todo.id)}
											aria-disabled={todo.expired}
											tabindex={todo.expired ? -1 : undefined}>{m.ais_view()}</a
										>
									{:else}
										<button
											type="button"
											class="btn btn-sm"
											disabled={todo.expired}
											aria-expanded={opened}
											aria-controls={'ais-detail-' + todo.id}
											onclick={() => toggleScript(todo.id)}
										>
											{opened ? m.ais_hide() : m.ais_view()}
										</button>
									{/if}
								</div>
							</div>
							{#if todo.needsVerify}
								<details class="px-4 pb-3 text-[0.8125rem]">
									<summary class="cursor-pointer text-warning select-none"
										>{m.approvals_verify_how()}</summary
									>
									<p class="mt-1 bb-muted">{m.approvals_unknown_help()}</p>
								</details>
							{/if}
							{#if opened && todo.source === 'script'}
								{@const item = todo.item as ScriptProposal}
								<div
									id={'ais-detail-' + todo.id}
									class="space-y-3 border-t border-base-300 bg-base-200/40 px-4 py-3 text-[0.8125rem]"
								>
									{#if item.rule}
										<p class="font-medium">
											{@render restated(ruleRestatement(item.rule, item.valid_hours ?? 0))}
										</p>
									{:else if scriptKindHelp[item.kind]}
										<p class="font-medium">{scriptKindHelp[item.kind]()}</p>
									{/if}
									{#if item.key}<ClientKeyNotice
											key={item.key}
											effect={item.rule ? 'grant' : 'change'}
										/>{/if}
									{#if item.note}
										<div>
											<p class="text-xs bb-subtle">{m.ais_client_note_label()}</p>
											<p class="bb-muted wrap-anywhere">{visibleText(item.note)}</p>
										</div>
									{/if}
									{#if item.version}
										<ScriptSource name={item.script} version={item.version} />
									{/if}
									{#if !item.rule}
										<!-- what the change may trade: always shown, loudly when nothing bounds it -->
										{#if item.slot && item.slot !== 'signal'}
											<p class="font-semibold text-error">{m.ais_slot_no_symbol_limit()}</p>
										{:else if item.symbols?.length}
											<p class="wrap-anywhere">
												<span class="bb-subtle">{m.ais_f_symbols()}</span>
												{visibleText(item.symbols.join(', '))}
											</p>
										{:else}
											<p class="font-semibold text-error">{m.ais_no_symbol_limit()}</p>
										{/if}
										{#if item.timeframes?.length || item.cron}
											<p class="wrap-anywhere">
												<span class="bb-subtle">{m.ais_triggers()}</span>
												{visibleText(
													[item.timeframes?.join(', '), item.cron].filter(Boolean).join(' · ')
												)}
											</p>
										{/if}
									{/if}
									{#if item.capabilities?.length}
										<p>
											<span class="bb-subtle">{m.ais_capabilities()}</span>
											{item.capabilities.map(capabilityName).join(', ')}
										</p>
									{/if}
									{#if item.reasons?.length}
										<div>
											<p class="mb-1 text-xs bb-subtle">{m.ais_why()}</p>
											<ul class="list-disc space-y-0.5 pl-5">
												{#each item.reasons as text, i (i)}<li class="wrap-anywhere">
														{text}
													</li>{/each}
											</ul>
										</div>
									{/if}
									{#if item.hints?.length}
										<div>
											<p class="mb-1 text-xs bb-subtle">{m.ais_hints()}</p>
											<ul class="list-disc space-y-0.5 pl-5">
												{#each item.hints as text, i (i)}<li class="wrap-anywhere">
														{text}
													</li>{/each}
											</ul>
										</div>
									{/if}
									{#if todo.self}
										<p class="bb-muted" role="status">{m.ais_self_approve()}</p>
									{:else if !proposals.data?.can_approve}
										<p class="bb-muted" role="status">{m.approvals_admin_required()}</p>
									{:else}
										<form
											class="flex flex-wrap items-end gap-x-4 gap-y-3"
											onsubmit={(e) => {
												e.preventDefault();
												void decideScript(todo.id, true);
											}}
										>
											<label
												class="flex min-w-0 flex-1 flex-col gap-1 text-sm sm:max-w-xs"
												for={'ais-pw-' + todo.id}
											>
												<span class="bb-muted">{m.approvals_password({ user })}</span>
												<input
													id={'ais-pw-' + todo.id}
													type="password"
													autocomplete="current-password"
													class="input input-sm w-full"
													bind:value={scriptPassword}
													disabled={!!scriptBusy}
													use:focusMe
												/>
											</label>
											<div class="flex flex-wrap gap-2">
												<button
													type="button"
													class="btn btn-sm btn-outline btn-error"
													disabled={!!scriptBusy}
													onclick={() => decideScript(todo.id, false)}
													>{m.approvals_reject()}</button
												>
												<button
													type="submit"
													class="btn btn-sm btn-primary"
													disabled={!scriptPassword || !!scriptBusy}
												>
													{#if scriptBusy === todo.id}<span
															class="loading loading-spinner loading-xs"
															aria-hidden="true"
														></span>{/if}{m.approvals_approve()}
												</button>
											</div>
										</form>
									{/if}
									{#if scriptNotice?.id === todo.id}
										<p class="text-error" role="alert">{scriptNotice.text}</p>
									{/if}
								</div>
							{/if}
						</li>
					{/each}
				</ul>
			{/if}
		</section>

		<!-- 3b. 生效中的限额规则（只读） -->
		<section class="bb-panel" aria-labelledby="ais-rules-h">
			<div class="bb-panel-head">
				<h2 class="bb-panel-title" id="ais-rules-h">
					{m.ais_rules_title()}<Tip text={m.ais_rules_desc()} />{#if rulesApply}<span
							class="ml-2 font-normal tabular-nums bb-subtle">{ruleNow}</span
						>{/if}
				</h2>
			</div>
			{#if limitRules?.data && ruleList.length}
				{#if limitRules.data.kill_switch}
					<p class="px-4 pb-2 text-[0.8125rem] text-warning" role="status">{m.ais_rules_kill()}</p>
				{:else if !limitRules.data.approvals_enabled}
					<p class="px-4 pb-2 text-[0.8125rem] text-warning" role="status">
						{m.ais_rules_disabled()}
					</p>
				{/if}
			{/if}
			{#if !limitRules}
				<div
					class="space-y-2.5 border-t border-base-300 p-4"
					role="status"
					aria-label={m.loading()}
				>
					<div class="skeleton h-4 w-64 max-w-full"></div>
					<div class="skeleton h-4 w-48 max-w-full"></div>
				</div>
			{:else if !limitRules.data}
				<div class="border-t border-base-300">
					<EmptyState
						tone="error"
						title={limitRules.code === 404 ? m.ais_unsupported() : m.ais_rules_error()}
					>
						{#if limitRules.code !== 404}<button
								type="button"
								class="btn btn-sm"
								onclick={loadAll}
								disabled={loadingAll}>{m.refresh()}</button
							>{/if}
					</EmptyState>
				</div>
			{:else if !limitRules.data.real_account && !ruleList.length}
				<div class="border-t border-base-300"><EmptyState title={m.ais_rules_paper()} /></div>
			{:else if ruleList.length === 0}
				<div class="border-t border-base-300">
					<EmptyState title={m.ais_rules_empty()} description={m.ais_rules_empty_desc()}>
						<div class="flex flex-wrap justify-center gap-2">
							<button type="button" class="btn btn-sm" onclick={openGuide}
								>{m.ais_rules_howto()}</button
							>
							<a
								class="btn btn-sm btn-ghost"
								href={docsHref}
								target="_blank"
								rel="noopener noreferrer"
								>{m.ais_guide_link()}<Icon name="external" class="size-3.5" /></a
							>
						</div>
					</EmptyState>
				</div>
			{:else}
				<div class="bb-scroll-x border-t border-base-300">
					<table class="table table-sm bb-cards">
						<thead>
							<tr>
								<th class="w-8 pl-4"><span class="sr-only">{m.details()}</span></th>
								<th>{m.ais_rcol_principal()}</th><th>{m.ais_rcol_actions()}</th>
								<th class="num">{m.ais_col_today_amount()}</th><th class="num"
									>{m.ais_col_today_count()}</th
								>
								<th class="num">{m.ais_rcol_valid()}</th><th class="pr-4">{m.status()}</th>
							</tr>
						</thead>
						<tbody>
							{#each ruleList as rule (rule.id)}
								{@const st = approvalRuleStatus(rule, now)}
								{@const amounts = amountUses(rule.daily_max_notional, rule.used_today.notional)}
								{@const calls = limitUse(rule.used_today.calls, rule.daily_max_calls)}
								{@const open = !!openRules[rule.id]}
								<tr class={st === 'active' ? '' : 'opacity-60'}>
									<td class="pl-4">
										<button
											type="button"
											class="btn btn-ghost btn-xs btn-square"
											aria-expanded={open}
											aria-controls="ais-rule-{rule.index}"
											aria-label={open
												? m.ais_rule_hide({ id: rule.id })
												: m.ais_rule_show({ id: rule.id })}
											onclick={() => {
												openRules[rule.id] = !open;
											}}
										>
											<Icon name={open ? 'chevron-down' : 'chevron-right'} class="size-4" />
										</button>
									</td>
									<td class="min-w-32">
										<span class="font-medium wrap-anywhere">{rule.principal}</span>
										{#if rule.principal === 'agent:*'}
											<span class="block text-xs font-medium text-warning"
												>{m.ais_rule_all_keys()}</span
											>
										{/if}
										<span class="block text-xs bb-subtle"
											>{rule.account}{#if rule.reduce_only}{DOT_SEP}{m.ais_reduce_tag()}{/if}</span
										>
									</td>
									<td
										data-label={m.ais_rcol_actions()}
										class="max-w-56"
										title={actionList(rule.actions)}
									>
										<span class="flex flex-wrap gap-1">
											{#each rule.actions as act (act)}<span class="badge badge-ghost badge-sm"
													>{orderActions[act]?.() ?? act}</span
												>{:else}{m.ais_rd_none()}{/each}
										</span>
									</td>
									<td data-label={m.ais_col_today_amount()} class="num">
										{#if amounts.length}
											<div class="flex flex-col items-end gap-2">
												{#each amounts as use (use.currency)}{@render useBar(
														use,
														m.ais_col_today_amount() + ' ' + use.currency
													)}{/each}
											</div>
										{:else}-{/if}
									</td>
									<td data-label={m.ais_col_today_count()} class="num"
										>{#if calls}{@render callsBar(calls, m.ais_col_today_count())}{:else}-{/if}</td
									>
									<td data-label={m.ais_rcol_valid()} class="num whitespace-nowrap"
										>{validityText(rule)}</td
									>
									<td data-label={m.status()} class="pr-4">
										<span
											class="badge badge-sm whitespace-nowrap {st === 'active'
												? 'badge-soft badge-success'
												: st === 'not_started'
													? 'badge-soft badge-warning'
													: 'badge-ghost'}">{ruleStates[st]()}</span
										>
									</td>
								</tr>
								{#if open}
									<tr id="ais-rule-{rule.index}">
										<td></td>
										<td colspan="6" class="pr-4 pb-4">
											<dl class="bb-dl">
												<dt>{m.ais_rd_pairs()}</dt>
												<dd class="wrap-anywhere">{joinList(rule.pairs)}</dd>
												<dt>{m.ais_rd_strategies()}</dt>
												<dd class="wrap-anywhere">{joinList(rule.strategies)}</dd>
												{#if rule.allow_symbols?.length}<dt>{m.ais_rd_symbols()}</dt>
													<dd class="wrap-anywhere">{joinList(rule.allow_symbols)}</dd>{/if}
												<dt>{m.ais_rd_per_order()}</dt>
												<dd class="num text-left">
													{#each Object.entries(rule.max_order ?? {}) as [cur, v] (cur)}<span
															class="block">{amount(v)} {cur}</span
														>{:else}{m.ais_rd_none()}{/each}
												</dd>
												<dt>
													{m.ais_rd_cumulative({ span: spanText(limitRules.data.window_seconds) })}
												</dt>
												<dd>
													{#each amountUses(rule.max_cumulative, rule.used_window.notional) as use (use.currency)}
														<span class="num block"
															>{amount(use.used)} / {amount(use.limit)}
															{use.currency}<span class="bb-subtle">
																· {use.over
																	? m.ais_use_full()
																	: m.ais_use_left({ n: amount(use.remaining) })}</span
															></span
														>
													{:else}{m.ais_rd_none()}{/each}
												</dd>
												<dt>{m.ais_rd_calls()}</dt>
												<dd class="num text-left">
													{rule.max_calls > 0
														? `${rule.used_window.calls} / ${rule.max_calls}`
														: m.ais_rd_none()}
												</dd>
												<dt>{m.ais_rd_in_flight()}</dt>
												<dd class="num text-left">
													{rule.max_in_flight > 0 ? rule.max_in_flight : m.ais_rd_none()}
												</dd>
												{#if rule.allow_params}<dt>{m.ais_rd_params()}</dt>
													<dd class="wrap-anywhere">{paramList(rule.allow_params)}</dd>{/if}
												{#if rule.valid_until_ms}<dt>{m.ais_rcol_valid()}</dt>
													<dd>
														{rule.valid_from_ms ? time(rule.valid_from_ms) + ' → ' : ''}{time(
															rule.valid_until_ms
														)}
													</dd>{/if}
											</dl>
											{#if rule.daily_max_notional || rule.daily_max_calls}<p
													class="mt-2 text-xs bb-subtle"
												>
													{m.ais_rd_daily_note()}
												</p>{/if}
										</td>
									</tr>
								{/if}
							{/each}
						</tbody>
					</table>
				</div>
			{/if}
		</section>

		<!-- 4. 脚本交易授权 -->
		<section class="bb-panel" aria-labelledby="ais-pre-h">
			<div class="bb-panel-head">
				<h2 class="bb-panel-title" id="ais-pre-h">
					{m.ais_pre_title()}<Tip text={m.ais_pre_desc()} />{#if pre?.data}<span
							class="ml-2 font-normal tabular-nums bb-subtle">{activeRules}</span
						>{/if}
				</h2>
				{#if pre?.data?.enabled && pre.data.can_create && !readOnly && !formOpen}
					<button type="button" class="btn btn-sm btn-primary" onclick={openForm}
						><Icon name="plus" class="size-4" />{m.ais_pre_new()}</button
					>
				{/if}
			</div>
			<div class="bb-section">
				{#if realState === 'paper'}
					<p class="text-[0.8125rem]" role="status">{m.ais_pre_paper()}</p>
				{:else if readOnly}
					<p class="flex flex-wrap items-center gap-x-3 gap-y-1 text-[0.8125rem]" role="status">
						<span>{m.ais_pre_readonly()}</span>
						<button type="button" class="btn btn-xs btn-ghost" onclick={openGuide}
							>{m.ais_how_to_enable()}</button
						>
					</p>
				{:else if pre?.data?.enabled && !pre.data.can_create}
					<p class="text-[0.8125rem] bb-muted" role="status">{m.ais_pre_admin_only()}</p>
				{/if}
			</div>

			{#if pre?.data && (pre.data.paused || pre.data.latched)}
				<div class="bb-section">
					<p class="text-[0.8125rem] font-semibold" role="alert">{m.ais_script_paused()}</p>
					<p class="mt-1 max-w-[68ch] text-[0.8125rem] bb-muted">
						{view.on ? m.ais_script_paused_kill() : m.ais_script_paused_desc()}
					</p>
					{#if !isAdmin}
						<p class="mt-2 text-[0.8125rem] bb-muted">{m.ais_resume_admin()}</p>
					{:else if !resumeOpen}
						<button
							type="button"
							class="btn btn-sm mt-2"
							disabled={view.on}
							bind:this={scriptResumeButton}
							onclick={() => {
								resumeOpen = true;
								resumeError = '';
							}}>{m.ais_script_resume()}</button
						>
					{:else}
						<form
							class="mt-2 flex flex-wrap items-end gap-3"
							use:escapeCancels={cancelScriptResume}
							onsubmit={(e) => {
								e.preventDefault();
								void resumeScripts();
							}}
						>
							<label
								class="flex min-w-0 flex-1 flex-col gap-1 text-sm sm:max-w-xs"
								for="ais-resume-pw"
							>
								<span class="bb-muted">{m.approvals_password({ user })}</span>
								<input
									id="ais-resume-pw"
									type="password"
									autocomplete="current-password"
									class="input input-sm w-full"
									bind:value={resumePassword}
									disabled={resumeBusy}
									use:focusMe
								/>
							</label>
							<button
								type="submit"
								class="btn btn-sm btn-primary"
								disabled={!resumePassword || resumeBusy}
							>
								{#if resumeBusy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
									></span>{/if}{m.ais_script_resume_do()}
							</button>
							<button
								type="button"
								class="btn btn-sm btn-ghost"
								disabled={resumeBusy}
								onclick={cancelScriptResume}>{m.cancel()}</button
							>
						</form>
						{#if resumeError}<p class="mt-2 text-[0.8125rem] text-error" role="alert">
								{resumeError}
							</p>{/if}
					{/if}
				</div>
			{/if}

			{#if formOpen}
				<form
					class="bb-section space-y-4"
					aria-labelledby="ais-form-h"
					onsubmit={(e) => {
						e.preventDefault();
						void submitRule();
					}}
				>
					<h3 class="bb-section-title" id="ais-form-h">{m.ais_pre_new()}</h3>
					<div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
						<label class="flex flex-col gap-1 text-sm sm:col-span-2" for="ais-f-script">
							<span class="bb-muted">{m.ais_f_script()}</span>
							<select
								id="ais-f-script"
								class="select select-sm w-full"
								value={form.script}
								disabled={formBusy || choicesState === 'loading'}
								onchange={(e) => pickScript(e.currentTarget.value)}
							>
								<option value=""
									>{choicesState === 'loading' ? m.loading() : m.ais_f_script_ph()}</option
								>
								{#each choices as c (c.name)}<option value={c.name}>{c.name}</option>{/each}
							</select>
							{#if choicesState === 'error'}
								<span class="text-xs text-error" role="alert">{m.ais_f_script_error()}</span>
							{:else if chosen}
								<span class="text-xs bb-subtle"
									>{chosen.active
										? m.ais_f_script_active({ v: chosen.version, hash: chosen.hash.slice(0, 8) })
										: m.ais_f_script_latest({
												v: chosen.version,
												hash: chosen.hash.slice(0, 8)
											})}</span
								>
							{:else if choicesState === 'idle' && choices.length === 0}
								<span class="text-xs bb-subtle">{m.ais_f_script_none()}</span>
							{/if}
						</label>
						<label class="flex flex-col gap-1 text-sm sm:col-span-2" for="ais-f-symbols">
							<span class="bb-muted">{m.ais_f_symbols()}</span>
							<input
								id="ais-f-symbols"
								class="input input-sm w-full"
								autocomplete="off"
								placeholder="BTC/USDT, ETH/USDT"
								bind:value={form.symbols}
								disabled={formBusy}
							/>
							<span class="text-xs bb-subtle">{m.ais_f_symbols_hint()}</span>
						</label>
						<label class="flex flex-col gap-1 text-sm" for="ais-f-max">
							<span class="bb-muted">{m.ais_f_max_cost()}{currency ? ` (${currency})` : ''}</span>
							<input
								id="ais-f-max"
								type="number"
								min="0"
								step="any"
								inputmode="decimal"
								class="input input-sm w-full num"
								bind:value={form.maxCost}
								disabled={formBusy}
							/>
						</label>
						<label class="flex flex-col gap-1 text-sm" for="ais-f-daily">
							<span class="bb-muted">{m.ais_f_daily()}{currency ? ` (${currency})` : ''}</span>
							<input
								id="ais-f-daily"
								type="number"
								min="0"
								step="any"
								inputmode="decimal"
								class="input input-sm w-full num"
								bind:value={form.dailyNotional}
								disabled={formBusy}
							/>
						</label>
						<label class="flex flex-col gap-1 text-sm" for="ais-f-count">
							<span class="bb-muted">{m.ais_f_count()}</span>
							<input
								id="ais-f-count"
								type="number"
								min="1"
								step="1"
								inputmode="numeric"
								class="input input-sm w-full num"
								bind:value={form.dailyCount}
								disabled={formBusy}
							/>
						</label>
						<label class="flex flex-col gap-1 text-sm" for="ais-f-valid">
							<span class="bb-muted">{m.ais_f_valid()}</span>
							<select
								id="ais-f-valid"
								class="select select-sm w-full"
								bind:value={form.validHours}
								disabled={formBusy}
							>
								{#each validOptions as [hours, label] (hours)}
									{#if hours <= (pre?.data?.max_valid_hours ?? MAX_VALID_HOURS)}<option
											value={hours}>{label()}</option
										>{/if}
								{/each}
							</select>
						</label>
					</div>
					<label class="flex w-fit items-center gap-2 text-sm" for="ais-f-reduce">
						<input
							id="ais-f-reduce"
							type="checkbox"
							class="checkbox checkbox-sm"
							bind:checked={form.reduceOnly}
							disabled={formBusy}
						/>
						<span>{m.ais_f_reduce()}</span>
					</label>
					{#if formErrors.includes('daily_below_order')}
						<p class="text-[0.8125rem] text-warning" role="status">{m.ais_f_daily_below()}</p>
					{/if}

					<div class="border-t border-base-300 pt-3">
						<p class="text-[0.8125rem] bb-subtle">{m.ais_restate_title()}</p>
						<p class="mt-1 max-w-[68ch] text-sm font-semibold" aria-live="polite">
							{#if sentence}{@render restated(sentence)}{:else}<span class="font-normal bb-subtle"
									>{m.ais_restate_incomplete()}</span
								>{/if}
						</p>
					</div>

					<div class="flex flex-wrap items-end gap-x-4 gap-y-3">
						<label class="flex min-w-0 flex-1 flex-col gap-1 text-sm sm:max-w-xs" for="ais-f-pw">
							<span class="bb-muted">{m.approvals_password({ user })}</span>
							<input
								id="ais-f-pw"
								type="password"
								autocomplete="current-password"
								class="input input-sm w-full"
								bind:value={formPassword}
								disabled={formBusy}
							/>
						</label>
						<div class="flex flex-wrap gap-2">
							<button
								type="button"
								class="btn btn-sm btn-ghost"
								disabled={formBusy}
								onclick={() => {
									formOpen = false;
									formPassword = '';
								}}>{m.cancel()}</button
							>
							<button
								type="submit"
								class="btn btn-sm btn-primary"
								disabled={formBusy || formErrors.length > 0 || !formPassword}
							>
								{#if formBusy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
									></span>{/if}{m.ais_f_submit()}
							</button>
						</div>
					</div>
					{#if formError}<p class="text-[0.8125rem] text-error" role="alert">{formError}</p>{/if}
				</form>
			{/if}

			{#if !pre}
				<div
					class="space-y-2.5 border-t border-base-300 p-4"
					role="status"
					aria-label={m.loading()}
				>
					<div class="skeleton h-4 w-64 max-w-full"></div>
					<div class="skeleton h-4 w-48 max-w-full"></div>
				</div>
			{:else if !pre.data}
				<div class="border-t border-base-300">
					<EmptyState
						tone="error"
						title={pre.code === 404 ? m.ais_unsupported() : m.ais_pre_error()}
					>
						{#if pre.code !== 404}<button
								type="button"
								class="btn btn-sm"
								onclick={loadAll}
								disabled={loadingAll}>{m.refresh()}</button
							>{/if}
					</EmptyState>
				</div>
			{:else if !pre.data.enabled}
				<div class="border-t border-base-300">
					<EmptyState title={m.ais_pre_disabled()} description={m.ais_pre_disabled_desc()} />
				</div>
			{:else if rules.length === 0}
				<div class="border-t border-base-300">
					<EmptyState title={m.ais_pre_empty()} description={m.ais_pre_empty_desc()} />
				</div>
			{:else}
				{#if revokeError}<p
						class="border-t border-base-300 px-4 py-2 text-[0.8125rem] text-error"
						role="alert"
					>
						{revokeError}
					</p>{/if}
				<div class="bb-scroll-x border-t border-base-300">
					<table class="table table-sm bb-cards">
						<thead>
							<tr>
								<th class="pl-4">{m.ais_f_script()}</th><th>{m.ais_f_symbols()}</th>
								<th class="num">{m.ais_col_per_order()}</th><th class="num"
									>{m.ais_col_today_amount()}</th
								>
								<th class="num">{m.ais_col_today_count()}</th><th class="num">{m.ais_col_left()}</th
								>
								<th>{m.status()}</th><th class="pr-4"></th>
							</tr>
						</thead>
						<tbody>
							{#each rules as rule (rule.id)}
								{@const st = ruleStatus(rule, now)}
								<tr class={st === 'active' ? '' : 'opacity-60'}>
									<td class="min-w-32 pl-4">
										<span class="font-medium wrap-anywhere">{rule.script}</span>
										<span class="block text-xs bb-subtle"
											>{rule.hash.slice(
												0,
												8
											)}{#if rule.reduce_only}{DOT_SEP}{m.ais_reduce_tag()}{/if}</span
										>
									</td>
									<td
										data-label={m.ais_f_symbols()}
										class="min-w-36 max-w-56 text-[0.8125rem]"
										title={rule.symbols.join(', ')}
									>
										{#each rule.symbols.slice(0, 3) as sym, i (i)}<span class="whitespace-nowrap"
												>{sym}{i < Math.min(rule.symbols.length, 3) - 1 ? ',' : ''}</span
											>{SPACE}{/each}{#if rule.symbols.length > 3}<span
												class="badge badge-ghost badge-sm"
												>{m.ais_more_n({ n: rule.symbols.length - 3 })}</span
											>{/if}
									</td>
									<td data-label={m.ais_col_per_order()} class="num whitespace-nowrap"
										>{rule.reduce_only ? '-' : amount(rule.max_cost)}</td
									>
									<td data-label={m.ais_col_today_amount()} class="num"
										>{#if rule.reduce_only}-{:else}{@render meter(
												rule.used_notional_today,
												rule.daily_max_notional,
												m.ais_col_today_amount()
											)}{/if}</td
									>
									<td data-label={m.ais_col_today_count()} class="num"
										>{#if rule.reduce_only}-{:else}{@render meter(
												rule.used_count_today,
												rule.daily_max_count,
												m.ais_col_today_count()
											)}{/if}</td
									>
									<td data-label={m.ais_col_left()} class="num whitespace-nowrap">
										{#if st === 'active'}{duration(remainingMs(rule.valid_until_ms, now)) ||
												'-'}{:else}-{/if}
									</td>
									<td data-label={m.status()}>
										<span
											class="badge badge-sm whitespace-nowrap {st === 'active'
												? 'badge-soft badge-success'
												: 'badge-ghost'}"
										>
											{st === 'active'
												? m.ais_rule_active()
												: st === 'revoked'
													? m.ais_rule_revoked()
													: m.approvals_expired()}
										</span>
									</td>
									<td class="w-40 whitespace-nowrap pr-4 text-right">
										{#if st === 'active'}
											{#if revokeId === rule.id}
												<span class="inline-flex items-center gap-1">
													<button
														type="button"
														class="btn btn-xs btn-error"
														disabled={revokeBusy}
														onclick={() => revoke(rule.id)}
													>
														{#if revokeBusy}<span
																class="loading loading-spinner loading-xs"
																aria-hidden="true"
															></span>{/if}{m.ais_revoke_confirm()}
													</button>
													<button
														type="button"
														class="btn btn-xs btn-ghost"
														disabled={revokeBusy}
														onclick={() => {
															revokeId = '';
														}}>{m.cancel()}</button
													>
												</span>
											{:else}
												<button
													type="button"
													class="btn btn-xs btn-ghost"
													disabled={!canWrite}
													onclick={() => {
														revokeId = rule.id;
														revokeError = '';
													}}>{m.ais_revoke()}</button
												>
											{/if}
										{/if}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{/if}
		</section>

		<!-- 5. 开启指南 -->
		<details class="bb-panel" bind:this={guideEl} bind:open={guideOpen}>
			<summary class="bb-panel-head cursor-pointer select-none">
				<h2 class="bb-panel-title">{m.ais_guide_title()}</h2>
				<Icon name={guideOpen ? 'chevron-down' : 'chevron-right'} class="size-4" />
			</summary>
			<div class="bb-section">
				<ol class="max-w-[68ch] list-decimal space-y-1.5 pl-5 text-[0.8125rem]">
					<li>{m.ais_guide_1()}</li>
					<li>{m.ais_guide_2()}</li>
					<li>{m.ais_guide_3()}</li>
					<li>{m.ais_guide_4()}</li>
					<li>{m.ais_guide_5()}</li>
				</ol>
				<p class="mt-3 text-[0.8125rem]">
					<a class="link link-primary" href={docsHref} target="_blank" rel="noopener noreferrer"
						>{m.ais_guide_link()}<Icon name="external" class="ml-1 inline size-3.5" /></a
					>
				</p>
			</div>
		</details>
	{/if}
</div>

<style>
	.ais-row {
		display: grid;
		gap: 0.25rem 1rem;
		align-items: center;
		padding: 0.625rem 1rem;
		grid-template-columns: minmax(0, 1fr);
	}
	.ais-head {
		display: none;
		padding-block: 0.375rem;
		font-size: 0.75rem;
		color: var(--bb-subtle);
	}
	.ais-cap {
		color: var(--bb-subtle);
		font-size: 0.75rem;
		margin-right: 0.375rem;
	}
	.ais-meta {
		display: flex;
		flex-wrap: wrap;
		gap: 0.25rem 1rem;
	}
	.ais-meta :global(.num) {
		text-align: left;
	}
	@media (max-width: 47.99rem) {
		.ais-row {
			grid-template-columns: minmax(0, 1fr) auto;
			grid-template-areas: 'item act' 'meta meta';
		}
		.ais-item {
			grid-area: item;
		}
		.ais-act {
			grid-area: act;
		}
		.ais-meta {
			grid-area: meta;
		}
	}
	@media (min-width: 48rem) {
		.ais-row {
			grid-template-columns: minmax(0, 2fr) minmax(9rem, 1fr) minmax(7rem, 1fr) 7rem 6rem;
		}
		.ais-head {
			display: grid;
		}
		.ais-cap {
			display: none;
		}
		.ais-meta {
			display: contents;
		}
		.ais-meta :global(.num) {
			text-align: right;
		}
	}
	summary {
		list-style: none;
	}
	summary::-webkit-details-marker {
		display: none;
	}
	summary:focus-visible {
		outline: 2px solid var(--color-primary);
		outline-offset: -2px;
	}
</style>
