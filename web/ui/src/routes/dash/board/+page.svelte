<script lang="ts">
	import SharedHistory from '$lib/dash/SharedHistory.svelte';
	import { displayTimezone } from '$lib/stores/timezone';
	import { onMount } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { getAccApi, postAccApi } from '$lib/netio';
	import { acc } from '$lib/dash/store';
	import { holdsRole } from '$lib/dash/roles';
	import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
	import {
		createReceiptSession,
		operationReceipt,
		type OperationReceipt
	} from '$lib/dash/operation-receipt';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { getExecutionStatus, watchDashboard, type ExecutionStatus } from '$lib/dash/events';
	import { progressView } from '$lib/dash/progress-view';
	import Lifecycle from '../../../lib/dash/Lifecycle.svelte';
	import AccountSnapshotView from '$lib/dash/AccountSnapshot.svelte';
	import PositionMode from '$lib/dash/PositionMode.svelte';
	import {
		baseTotal,
		entryBlockReasons,
		type EntryBlockCode,
		liveAlerts,
		readAccountSnapshot,
		type AccountSnapshot
	} from '$lib/dash/account-snapshot';
	import { fmtTime, getUTCStamp } from '$lib/dateutil';
	import { fmtAmount, moneyDigits } from '$lib/common';
	import { fmtProfitFactor } from '$lib/dash/perf';
	import Icon from '$lib/Icon.svelte';
	import ConnectHint from '$lib/ai/ConnectHint.svelte';
	import { EmptyState, Kpi, PageHeader, Panel, PnlCurve, Skeleton } from '$lib/ui';
	import {
		buildEquityCurve,
		curvePrefsKey,
		parseCurvePrefs,
		pnlRangeStart,
		refreshWait,
		resolveKind,
		type Availability,
		type EquityKind,
		type PnlRange
	} from '$lib/dash/pnl-curve';
	import type { EquityPoint } from '$lib/ui/PnlCurve.svelte';
	import { approvalList } from '$lib/dash/approvals';

	interface BalanceItem {
		symbol: string;
		total: number;
		upol: number;
		free: number;
		used: number;
		total_fiat: number;
	}

	interface BotStatus {
		cpuPct: number;
		ramPct: number;
		lastProcess: number;
		allowTradeAt: number;
		doneProfitPctMean: number;
		doneProfitMean: number;
		doneProfitPctSum: number;
		doneProfitSum: number;
		allProfitPctMean: number;
		allProfitMean: number;
		allProfitPctSum: number;
		allProfitSum: number;
		orderNum: number;
		doneOrderNum: number;
		firstOdTs: number;
		lastOdTs: number;
		avgDuration: number;
		bestPair: string;
		bestProfitPct: number;
		winNum: number;
		lossNum: number;
		profitFactor: number | null;
		winRate: number;
		expectancy: number;
		expectancyRatio: number;
		maxDrawdownPct: number;
		maxDrawdownVal: number;
		totalCost: number;
		botStartMs: number;
		balanceTotal: number;
		balanceItems: BalanceItem[];
		runTfs: string[];
		markets: { label: string; data_venue: string; trade_venue?: string; type?: string }[];
		pairs: string[];
		env: string;
	}

	let data = $state<BotStatus>({
		cpuPct: 0,
		ramPct: 0,
		lastProcess: 0,
		allowTradeAt: 0,
		doneProfitPctMean: 0,
		doneProfitMean: 0,
		doneProfitPctSum: 0,
		doneProfitSum: 0,
		allProfitPctMean: 0,
		allProfitMean: 0,
		allProfitPctSum: 0,
		allProfitSum: 0,
		orderNum: 0,
		doneOrderNum: 0,
		firstOdTs: 0,
		lastOdTs: 0,
		avgDuration: 0,
		bestPair: '',
		bestProfitPct: 0,
		winNum: 0,
		lossNum: 0,
		profitFactor: 0,
		winRate: 0,
		expectancy: 0,
		expectancyRatio: 0,
		maxDrawdownPct: 0,
		maxDrawdownVal: 0,
		totalCost: 0,
		botStartMs: 0,
		balanceTotal: 0,
		balanceItems: [],
		runTfs: [],
		markets: [],
		pairs: [],
		env: ''
	});

	// statistics have not arrived yet: show placeholders instead of misleading zeros
	let statsLoaded = $state(false);
	let delayHours = $state(3);
	const receiptSession = createReceiptSession();
	let timingReceipt = $state<OperationReceipt>();
	let walletReceipt = $state<OperationReceipt>();
	let balanceState = $state<'loading' | 'ready' | 'unavailable'>('loading');
	// Per-currency snapshot with positions; null while the back end has none (legacy per-coin rows then)
	let snapshot = $state<AccountSnapshot | null>(null);
	let execution = $state<ExecutionStatus | null>(null);
	let executionFailed = $state(false);
	const progress = $derived(progressView(execution, executionFailed));
	const alerts = $derived(liveAlerts(execution));
	const blockLabels: Record<EntryBlockCode, () => string> = {
		no_trade: m.entry_block_no_trade,
		risk_frozen: m.entry_block_risk_frozen,
		account_not_ready: m.entry_block_account_not_ready,
		order_rate_halt: m.entry_block_order_rate_halt,
		operator: m.entry_block_operator,
		loss_stop: m.entry_block_loss_stop,
		maintenance_margin: m.entry_block_maintenance_margin,
		gate: m.entry_block_gate
	};
	const blockReasons = $derived(entryBlockReasons(execution));
	const accountBlocked = $derived(blockReasons.length > 0);
	const snapshotTotal = $derived(snapshot ? baseTotal(snapshot) : null);
	// account money: coin-settled accounts need more than cents
	const moneyMax = $derived(moneyDigits(execution?.currency ?? snapshot?.base));
	const alertTitles = {
		risk_frozen: m.risk_frozen_title,
		settlement: m.mm_alert_settlement,
		order_halt: m.mm_alert_order_halt,
		roll_failed: m.mm_alert_roll_failed,
		exit_lost: m.mm_alert_exit_lost
	};
	const alertHints = {
		risk_frozen: () => m.risk_frozen_hint(),
		settlement: (detail: string) => m.mm_alert_settlement_hint({ detail }),
		order_halt: (detail: string) => m.mm_alert_order_halt_hint({ detail }),
		roll_failed: (detail: string) => m.mm_alert_roll_failed_hint({ detail }),
		exit_lost: (detail: string) => m.mm_alert_exit_lost_hint({ detail })
	};
	// Date.now() is not reactive: tick so an expired pause stops reading as "no entries"
	let now = $state(getUTCStamp());
	let entryStatus = $derived(
		data.allowTradeAt <= now
			? m.allow_entry()
			: m.no_entry_until({ date: fmtTime(data.allowTradeAt, $displayTimezone, true) })
	);

	// the server refuses these writes to other roles; the controls are not offered to them
	const canDelayEntry = $derived(holdsRole($acc.role, 'trade'));
	const canRefreshWallet = $derived(holdsRole($acc.role, 'operate'));

	async function saveAllowEntry() {
		// a cleared field is null, which would post 0 and lift an existing pause
		if (delayHours == null || !(delayHours >= 0)) return;
		const secs = delayHours * 3600;
		const isCurrent = receiptSession.capture();
		const rsp = await postAccApi('/delay_entry', { secs });
		if (!isCurrent()) return;
		timingReceipt = operationReceipt(rsp.code === 200 && !rsp.allowTradeAt ? { code: 400 } : rsp);
		if (rsp.code === 200 && rsp.allowTradeAt) {
			data.allowTradeAt = rsp.allowTradeAt;
			now = getUTCStamp(); // a lifted pause must not read as paused until the next tick
		}
	}

	async function refreshWallet() {
		const isCurrent = receiptSession.capture();
		const rsp = await postAccApi('/refresh_wallet', {});
		if (!isCurrent()) return;
		walletReceipt = operationReceipt(rsp);
		if (rsp.code === 200) {
			data.balanceTotal = rsp.total ?? 0;
			data.balanceItems = rsp.items ?? [];
			balanceState = 'ready';
		}
		await loadSnapshot();
	}

	async function loadExecution(isCurrent: () => boolean = () => true) {
		const status = await getExecutionStatus();
		if (!isCurrent()) return;
		execution = status;
		executionFailed = status === null;
	}

	function retryExecution() {
		executionFailed = false;
		void loadExecution(receiptSession.capture());
	}

	async function loadSnapshot(isCurrent: () => boolean = () => true) {
		const response = await getAccApi('/account_snapshot');
		if (!isCurrent()) return;
		snapshot = response.code === 200 ? readAccountSnapshot(response) : null;
	}

	onMount(() => {
		const clock = setInterval(() => (now = getUTCStamp()), 5000);
		const unsubscribe = acc.subscribe((account) => {
			if (receiptSession.select(account)) timingReceipt = walletReceipt = undefined;
			selectCurveAccount(account.id);
		});
		return () => {
			receiptSession.select();
			unsubscribe();
			clearInterval(clock);
			clearTimeout(curveTimer);
			curveRequest++;
		};
	});

	const checks = [
		{ key: 'process', label: m.live_process },
		{ key: 'market', label: m.live_market_freshness },
		{ key: 'connection', label: m.live_execution_connection },
		{ key: 'reconciliation', label: m.live_reconciliation },
		{ key: 'strategy', label: m.live_strategy_progress }
	] as const;
	const states = {
		normal: { label: m.live_normal, color: 'text-success', badge: 'badge-success' },
		stalled: { label: m.live_stalled, color: 'text-warning', badge: 'badge-warning' },
		error: { label: m.live_error, color: 'text-error', badge: 'badge-error' },
		unknown: { label: m.live_unknown, color: 'bb-muted', badge: '' }
	};

	// 待审批数据由外壳定时刷新，这里只读取同一个 store，不额外发请求
	const approvals = $derived($approvalList?.data?.enabled ? $approvalList.data : undefined);
	const pendingItems = $derived(approvals?.items.filter((item) => item.status === 'pending') ?? []);
	const approvalActions: Record<string, () => string> = {
		close_order: m.approvals_action_close,
		close_all_orders: m.approvals_action_close_all,
		force_enter: m.approvals_action_enter,
		set_job_params: m.approvals_action_params,
		enable_job: m.approvals_action_enable_job,
		disable_job: m.approvals_action_disable_job,
		pause_entries: m.approvals_action_pause,
		resume_entries: m.approvals_action_resume
	};

	const entryAllowed = $derived(data.allowTradeAt <= now);
	const envText = $derived(
		data.env === 'dry_run'
			? m.env_dry_run()
			: data.env === 'prod'
				? m.env_prod()
				: data.env === 'test'
					? m.env_test()
					: data.env
	);

	function marketsText(markets: BotStatus['markets']) {
		return markets.map((item) => `${item.trade_venue || item.data_venue}.${item.label}`).join(', ');
	}

	function signed(value: number, digits: number, max: number = digits) {
		return (value > 0 ? '+' : '') + fmtAmount(value, max, digits);
	}
	const signedPct = (value: number) => signed(value, 1) + '%';
	/** CPU/RAM usage colouring: warn above 80%, error above 95% */
	const loadCls = (pct: number) => (pct > 95 ? 'text-error' : pct > 80 ? 'text-warning' : '');

	// 权益曲线：数据来自 /equity_curve；数据源与区间按机器人账户保存在 localStorage
	type CurveState = 'loading' | 'ready' | 'failed' | 'unsupported';
	const CURVE_GAP_MS = 30_000;
	let curveKind = $state<EquityKind>('bot');
	let curveRange = $state<PnlRange>('30');
	let curveAvail = $state<Availability>({});
	let curvePoints = $state<EquityPoint[]>([]);
	let curveCurrency = $state('');
	let curveState = $state<CurveState>('loading');
	let curveAccount = '';
	let statsShared = $state(false);
	let curveShared = $state(false);
	let curveRequest = 0;
	let curveLoadedAt: Partial<Record<EquityKind, number>> = {};
	let curveTimer: ReturnType<typeof setTimeout> | undefined;
	const curveRanges: { key: PnlRange; label: () => string }[] = [
		{ key: '7', label: m.rv_pnl_range_7 },
		{ key: '30', label: m.rv_pnl_range_30 },
		{ key: '90', label: m.rv_pnl_range_90 },
		{ key: 'all', label: m.all }
	];
	const curveKinds: { key: EquityKind; label: () => string }[] = [
		{ key: 'bot', label: m.eq_kind_bot },
		{ key: 'exchange', label: m.eq_kind_exchange }
	];
	const curveBlocked = (kind: EquityKind) => curveAvail[kind] === false;
	const curveBlockedReason = (kind: EquityKind) =>
		kind === 'exchange' && $acc.env === 'dry_run' ? m.eq_no_exchange() : m.eq_no_records();

	function saveCurvePrefs() {
		try {
			localStorage.setItem(
				curvePrefsKey(curveAccount),
				JSON.stringify({ kind: curveKind, range: curveRange })
			);
		} catch {
			/* 存储不可用时只在本次会话生效 */
		}
	}

	// 切换账户：读取该账户保存的选择，并丢弃上一个账户的曲线与定时器
	function selectCurveAccount(id: string) {
		if (id === curveAccount) return;
		curveAccount = id;
		clearTimeout(curveTimer);
		curveTimer = undefined;
		curveRequest++;
		let raw: string | null = null;
		try {
			raw = localStorage.getItem(curvePrefsKey(id));
		} catch {
			/* 读取失败使用默认值 */
		}
		const prefs = parseCurvePrefs(raw);
		curveKind = prefs.kind;
		curveRange = prefs.range;
		curveAvail = {};
		curvePoints = [];
		curveState = 'loading';
		curveLoadedAt = {};
	}

	async function loadCurve(isCurrent: () => boolean = () => true, allowFallback = true) {
		const request = ++curveRequest;
		const account = curveAccount;
		const kind = curveKind;
		const response = await getAccApi('/equity_curve', {
			kind,
			start_ms: pnlRangeStart(curveRange, Date.now()),
			max_points: 600
		});
		if (request !== curveRequest || account !== curveAccount || !isCurrent()) return;
		if (response.code === 404 || response.code === 405) {
			curvePoints = [];
			curveState = 'unsupported';
			return;
		}
		if (response.code !== 200) {
			curveState = 'failed';
			return;
		}
		const curve = buildEquityCurve(response);
		curveAvail = curve.available;
		const resolved = resolveKind(kind, curve.available);
		if (resolved !== kind && allowFallback) {
			curveKind = resolved;
			curvePoints = [];
			curveState = 'loading';
			await loadCurve(isCurrent, false);
			return;
		}
		curveLoadedAt[kind] = Date.now();
		curvePoints = curve.points;
		curveShared = !!response.history_shared_across_accounts;
		curveCurrency = curve.currency;
		curveState = 'ready';
	}

	// 订单与余额事件触发的刷新：同一数据源 30 秒内只请求一次，期间的事件合并为到期后的一次请求
	function refreshCurve(isCurrent: () => boolean): Promise<void> | undefined {
		if (curveState === 'unsupported') return;
		const wait = refreshWait(curveLoadedAt[curveKind] ?? 0, Date.now(), CURVE_GAP_MS);
		if (wait === 0) {
			clearTimeout(curveTimer);
			curveTimer = undefined;
			return loadCurve(isCurrent);
		}
		curveTimer ??= setTimeout(() => {
			curveTimer = undefined;
			if (isCurrent()) void loadCurve(isCurrent);
		}, wait);
	}

	function pickCurve(patch: { kind?: EquityKind; range?: PnlRange }) {
		if ((patch.kind ?? curveKind) === curveKind && (patch.range ?? curveRange) === curveRange)
			return;
		curveKind = patch.kind ?? curveKind;
		curveRange = patch.range ?? curveRange;
		saveCurvePrefs();
		curvePoints = [];
		curveState = 'loading';
		void loadCurve();
	}

	onMount(() =>
		watchDashboard(
			['execution', 'orders', 'balance'],
			async (changed, isCurrent) => {
				if (!isCurrent()) return;
				const requests: Promise<void>[] = [];
				if (changed.has('execution')) {
					requests.push(loadExecution(isCurrent));
				}
				if (changed.has('orders') || changed.has('balance')) {
					requests.push(
						getAccApi('/statistics').then((response) => {
							if (isCurrent() && response.code === 200) {
								Object.assign(data, response);
								statsShared = !!response.history_shared_across_accounts;
								statsLoaded = true;
							}
						})
					);
					{
						const refresh = refreshCurve(isCurrent);
						if (refresh) requests.push(refresh);
					}
				}
				if (changed.has('balance')) {
					requests.push(
						getAccApi('/bot_info').then((response) => {
							if (isCurrent() && response.code === 200) Object.assign(data, response);
						}),
						loadSnapshot(isCurrent),
						getAccApi('/balance').then((response) => {
							if (!isCurrent()) return;
							balanceState = response.code === 200 ? 'ready' : 'unavailable';
							if (response.code === 200) {
								data.balanceTotal = response.total ?? 0;
								data.balanceItems = response.items ?? [];
							}
						})
					);
				}
				await Promise.all(requests);
			},
			['orders']
		)
	);
</script>

<div class="bb-page">
	<PageHeader title={m.nav_overview()}>
		{#snippet meta()}
			<!-- a failed read leaves the old pause time: do not call that "entries allowed" -->
			<span
				class="badge badge-soft {executionFailed
					? ''
					: entryAllowed && !accountBlocked
						? 'badge-success'
						: 'badge-warning'}"
				>{executionFailed
					? m.live_unknown()
					: accountBlocked
						? m.exec_entry_paused()
						: entryStatus}</span
			>
			{#if accountBlocked}<span class="text-[0.8125rem] text-warning"
					>{blockReasons.map((code) => blockLabels[code]()).join(' · ')}</span
				>{/if}
			{#if data.markets?.length}<span
					class="max-w-[28rem] truncate text-[0.8125rem] bb-muted"
					title={marketsText(data.markets)}>{marketsText(data.markets)}</span
				>{/if}
		{/snippet}
		{#snippet actions()}
			{#if canDelayEntry}
				<a class="btn btn-sm btn-outline btn-warning bb-tap" href="#entry-control"
					>{m.ux23_pause_or_close()}</a
				>
			{/if}
		{/snippet}
	</PageHeader>
	<ConnectHint live={true} />
	<SharedHistory show={statsShared || curveShared} />

	<nav class="bb-health" aria-label={m.dashm_health()}>
		{#each checks as check (check.key)}
			{@const signal = execution?.health[check.key]}
			{@const state = states[signal?.state ?? 'unknown']}
			<a
				href={check.key === 'strategy'
					? '#strategy-bars'
					: localizeHref('/dash/log?topic=' + check.key)}
				title={check.key === 'strategy' ? undefined : m.board_health_open_logs()}
			>
				<span class="text-xs bb-subtle">{check.label()}</span>
				<span class="flex items-baseline gap-2">
					<span class="flex items-center gap-1.5 text-sm font-semibold {state.color}">
						<span class="bb-dot" aria-hidden="true"></span>{state.label()}
					</span>
					<span
						class="ml-auto truncate text-xs bb-subtle"
						title={fmtTime(signal?.updated_ms, $displayTimezone)}
					>
						{fmtTime(signal?.updated_ms, $displayTimezone, true)}
					</span>
				</span>
			</a>
		{/each}
	</nav>

	{#if alerts.length}
		<div class="flex flex-col gap-2" role="alert" aria-label={m.mm_alerts_label()}>
			{#each alerts as alert (alert.kind + alert.detail + (alert.sinceMS ?? ''))}
				<div
					class="alert alert-soft {alert.kind === 'settlement'
						? 'alert-warning'
						: 'alert-error'} py-2"
				>
					<span
						class="badge badge-sm {alert.kind === 'settlement' ? 'badge-warning' : 'badge-error'}"
						>{alertTitles[alert.kind]()}</span
					>
					<span class="min-w-0 text-[0.8125rem] wrap-anywhere"
						>{alertHints[alert.kind](alert.detail)}
						{#if alert.kind === 'risk_frozen'}<a class="link" href={localizeHref('/dash/risk')}
								>{m.exec_risk_title()}</a
							>{/if}
						{#if alert.sinceMS}<span class="bb-subtle"
								>{fmtTime(alert.sinceMS, $displayTimezone, true)}</span
							>{/if}</span
					>
				</div>
			{/each}
		</div>
	{/if}

	<div class="bb-kpis">
		{#if execution?.equity != null}
			<Kpi
				label={m.exec_equity()}
				value={fmtAmount(execution.equity, moneyMax, 2)}
				sub={execution.available != null
					? `${m.exec_available()} ${fmtAmount(execution.available, moneyMax, 2)} ${execution.currency ?? ''}`
					: execution.currency}
			/>
		{:else}
			<Kpi
				label={snapshot ? m.mm_base_total({ base: snapshot.base }) : m.wallet_total()}
				value={snapshotTotal
					? snapshotTotal.value != null
						? fmtAmount(snapshotTotal.value, moneyMax, 2)
						: '-'
					: balanceState === 'ready'
						? fmtAmount(data.balanceTotal, moneyMax, 2)
						: '-'}
				sub={snapshotTotal?.missing.length
					? m.mm_total_unavailable({ currencies: snapshotTotal.missing.join(', ') })
					: balanceState === 'loading'
						? m.loading()
						: balanceState === 'unavailable'
							? m.live_balance_unavailable()
							: undefined}
			/>
		{/if}
		<Kpi
			label={m.dashm_kpi_total_pnl()}
			value={statsLoaded ? signed(data.allProfitSum, 2, moneyMax) : null}
			trend={statsLoaded ? data.allProfitSum : null}
			sub={statsLoaded ? `${m.total_profit_rate()} ${signedPct(data.allProfitPctSum)}` : undefined}
		/>
		<Kpi
			label={m.dashm_kpi_closed_pnl()}
			value={statsLoaded ? signed(data.doneProfitSum, 2, moneyMax) : null}
			trend={statsLoaded ? data.doneProfitSum : null}
			sub={statsLoaded ? `${m.total_profit_rate()} ${signedPct(data.doneProfitPctSum)}` : undefined}
		/>
		<Kpi
			label={m.board_kpi_max_dd()}
			hint={m.board_max_dd_tip()}
			value={statsLoaded ? `${fmtAmount(data.maxDrawdownPct, 1, 1)}%` : null}
			tone={statsLoaded && data.maxDrawdownPct > 0 ? 'danger' : 'neutral'}
			sub={statsLoaded ? fmtAmount(data.maxDrawdownVal, moneyMax, 2) : undefined}
		/>
		<Kpi
			label={m.board_kpi_expectancy()}
			hint={m.board_expectancy_tip()}
			value={statsLoaded ? signed(data.expectancy, 2, moneyMax) : null}
			trend={statsLoaded ? data.expectancy : null}
			sub={statsLoaded
				? m.board_expectancy_ratio({ v: fmtAmount(data.expectancyRatio, 2, 2) })
				: undefined}
		/>
		<Kpi
			label={m.board_kpi_open_closed()}
			value={statsLoaded ? `${data.orderNum - data.doneOrderNum} / ${data.doneOrderNum}` : null}
			sub={`${m.watch_pairs()} ${data.pairs.length}`}
		/>
		<Kpi
			label={m.board_kpi_wlr()}
			hint={m.board_wlr_tip()}
			sub={statsLoaded
				? `${m.profit_factor()} ${fmtProfitFactor(data.profitFactor, data.winNum)}`
				: undefined}
		>
			{#if statsLoaded}
				<span class="up">{data.winNum}</span><span class="mx-1 bb-subtle font-normal">/</span><span
					class="down">{data.lossNum}</span
				><span class="mx-1 bb-subtle font-normal">/</span>{(data.winRate * 100).toFixed(0)}%
			{:else}-{/if}
		</Kpi>
	</div>

	<div class="grid gap-4 [grid-template-columns:repeat(auto-fit,minmax(min(100%,20rem),1fr))]">
		{#if approvals}
			<Panel title={m.approvals_pending()} count={approvals.pending_count} flush>
				{#snippet actions()}
					<a class="btn btn-ghost btn-xs" href={localizeHref('/dash/approvals')}>
						{m.approvals_title()}<Icon name="arrow-right" class="size-3.5" />
					</a>
				{/snippet}
				{#if pendingItems.length}
					<ul>
						{#each pendingItems.slice(0, 5) as item (item.id)}
							<li class="border-b border-base-300 last:border-b-0">
								<a
									class="bb-pending"
									href={localizeHref('/dash/approvals?id=' + encodeURIComponent(item.id))}
								>
									<span class="min-w-0">
										<span class="block text-[0.8125rem] font-medium wrap-anywhere"
											>{approvalActions[item.action]?.() ?? item.action}</span
										>
										<span class="block text-xs bb-subtle wrap-anywhere">
											{item.applicant} ·
											<span class="whitespace-nowrap"
												>{fmtTime(item.created_at_ms, $displayTimezone, true)}</span
											>
										</span>
									</span>
									<span class="btn btn-primary btn-xs ml-auto shrink-0">{m.approvals_review()}</span
									>
								</a>
							</li>
						{/each}
					</ul>
				{:else}
					<p class="px-4 py-3 text-[0.8125rem] bb-muted">{m.dashm_pending_none()}</p>
				{/if}
			</Panel>
		{/if}

		{#if $acc.role}
			<Panel id="entry-control" class="scroll-mt-16" title={m.dashm_entry_control()}>
				{#if !entryAllowed}
					<p class="text-[0.8125rem] font-medium text-warning">{entryStatus}</p>
				{/if}
				{#if canDelayEntry}
					<form
						class="flex items-end gap-2 {entryAllowed ? '' : 'mt-3'}"
						novalidate
						onsubmit={(event) => {
							event.preventDefault();
							saveAllowEntry();
						}}
					>
						<label class="flex min-w-0 flex-1 flex-col gap-1 text-sm">
							<span class="bb-muted">{m.delay_hours()}</span>
							<input
								type="number"
								class="input input-sm w-full"
								bind:value={delayHours}
								min="0"
								max="9999"
								step="0.1"
							/>
						</label>
						<button type="submit" class="btn btn-sm bb-tap"
							>{delayHours === 0 ? m.live_resume_entry() : m.live_pause_entry()}</button
						>
					</form>
					<p class="mt-2 text-xs bb-muted">{m.ux23_pause_scope({ account: $acc.account })}</p>
				{:else}
					<p class="text-[0.8125rem] bb-muted">{m.ux23_role_no_stop({ account: $acc.account })}</p>
				{/if}
				{#if holdsRole($acc.role, 'trade')}
					<p class="mt-2 text-xs bb-muted">
						<a class="link link-primary" href={localizeHref('/dash/order')}>{m.ux23_close_hint()}</a
						>
					</p>
				{/if}
				{#if timingReceipt}
					<div class="mt-2">
						<OperationReceiptView
							receipt={timingReceipt}
							action={m.dashm_entry_control()}
							success={m.u6_receipt_entry_updated()}
						/>
					</div>
				{/if}
			</Panel>
		{/if}
	</div>

	<div class="grid items-start gap-4 xl:grid-cols-[minmax(0,1fr)_22rem]">
		<div class="flex min-w-0 flex-col gap-4">
			<Panel
				title={m.eq_title()}
				hint={curveKind === 'bot' ? m.eq_note_bot() : m.eq_note_exchange()}
			>
				{#snippet actions()}
					{#if curveState !== 'unsupported'}
						<div class="join" role="group" aria-label={m.eq_kind()}>
							{#each curveKinds as option (option.key)}
								<button
									type="button"
									class="btn btn-xs join-item {curveKind === option.key ? 'is-on' : ''}"
									aria-pressed={curveKind === option.key}
									disabled={curveBlocked(option.key)}
									title={curveBlocked(option.key) ? curveBlockedReason(option.key) : undefined}
									onclick={() => pickCurve({ kind: option.key })}>{option.label()}</button
								>
							{/each}
						</div>
						<div class="join" role="group" aria-label={m.rv_pnl_range()}>
							{#each curveRanges as option (option.key)}
								<button
									type="button"
									class="btn btn-xs join-item {curveRange === option.key ? 'is-on' : ''}"
									aria-pressed={curveRange === option.key}
									onclick={() => pickCurve({ range: option.key })}>{option.label()}</button
								>
							{/each}
						</div>
					{/if}
				{/snippet}
				{#if curveState === 'unsupported'}
					<EmptyState title={m.eq_unsupported()} />
				{:else if curveState === 'loading' && !curvePoints.length}
					<div class="skeleton h-[220px] w-full" aria-hidden="true"></div>
				{:else if curveState === 'failed' && !curvePoints.length}
					<EmptyState tone="error" title={m.eq_failed()} />
				{:else if curveBlocked('bot') && curveBlocked('exchange')}
					<EmptyState title={m.eq_unavailable()} />
				{:else if !curvePoints.length}
					<EmptyState title={m.eq_empty()} />
				{:else}
					<PnlCurve
						points={curvePoints}
						kind={curveKind}
						currency={curveCurrency}
						zone={$displayTimezone}
					/>
				{/if}
			</Panel>
			<Panel
				id="strategy-bars"
				class="scroll-mt-16"
				title={m.live_strategy_progress()}
				count={execution?.strategy_jobs?.length || undefined}
				flush
			>
				{#if progress === 'list' && execution?.strategy_jobs}
					<div class="bb-scroll-x max-h-[26rem] overflow-auto">
						<table class="table table-sm table-pin-rows">
							<thead>
								<tr>
									<th class="w-full">{m.result_strategy_id()}</th>
									<th class="max-sm:hidden">{m.factor_instrument()}</th>
									<th class="max-sm:hidden">{m.timeframe()}</th>
									<th>{m.status()}</th>
									<th>{m.live_last_bar()}</th>
									<th class="max-sm:hidden">{m.live_expected_bar()}</th>
								</tr>
							</thead>
							<tbody>
								{#each execution.strategy_jobs as job (JSON.stringify( [job.pair, job.tf, job.strategy] ))}
									{@const state = states[job.state] ?? states.unknown}
									<tr>
										<!-- 策略名占剩余宽度并截断；手机宽度下品种与周期并入第二行 -->
										<td class="w-full max-w-0">
											<span class="block min-w-[6.5rem] truncate" title={job.strategy}
												>{job.strategy}</span
											>
											<span class="block truncate text-xs bb-muted sm:hidden"
												>{job.pair} · {job.tf}</span
											>
										</td>
										<td class="whitespace-nowrap font-medium max-sm:hidden">{job.pair}</td>
										<td class="bb-muted max-sm:hidden">{job.tf}</td>
										<td
											><span class="badge badge-soft badge-sm whitespace-nowrap {state.badge}"
												>{state.label()}</span
											></td
										>
										<td
											class="whitespace-nowrap"
											title={fmtTime(job.last_bar_ms, $displayTimezone)}
										>
											<span class="sm:hidden"
												>{fmtTime(job.last_bar_ms, $displayTimezone, true)}</span
											>
											<span class="max-sm:hidden">{fmtTime(job.last_bar_ms, $displayTimezone)}</span
											>
										</td>
										<td class="whitespace-nowrap max-sm:hidden"
											>{fmtTime(job.expected_bar_ms, $displayTimezone)}</td
										>
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
				{:else if progress === 'loading'}
					<div class="p-4"><Skeleton lines={3} /></div>
				{:else if progress === 'error'}
					<EmptyState tone="error" icon="alert" title={m.ui_load_failed()}>
						<button type="button" class="btn btn-sm" onclick={retryExecution}>{m.refresh()}</button>
					</EmptyState>
				{:else}
					<EmptyState title={m.no_data()} description={m.dashm_progress_empty()}>
						<a class="btn btn-sm" href={localizeHref('/dash/strat_job')}>{m.strat_job()}</a>
					</EmptyState>
				{/if}
			</Panel>

			{#if snapshot}
				{#if walletReceipt}
					<div class="px-1">
						<OperationReceiptView
							receipt={walletReceipt}
							action={m.refresh()}
							success={m.u6_receipt_wallet_refreshed()}
						/>
					</div>
				{/if}
				<AccountSnapshotView
					{snapshot}
					refresh={data.env !== 'dry_run' && canRefreshWallet ? refreshWallet : undefined}
				/>
			{:else}
				<Panel title={m.wallet_balance()} flush>
					{#snippet actions()}
						{#if data.balanceItems.length > 1}
							<span class="num text-[0.8125rem] bb-muted"
								>{m.total()}
								<span class="font-semibold text-base-content">{fmtAmount(data.balanceTotal)}</span
								></span
							>
						{/if}
						{#if data.env !== 'dry_run' && canRefreshWallet}
							<button type="button" class="btn btn-ghost btn-xs" onclick={refreshWallet}>
								<Icon name="refresh" class="size-3.5" />{m.refresh()}
							</button>
						{/if}
					{/snippet}
					{#if walletReceipt}
						<div class="border-b border-base-300 px-4 py-2">
							<OperationReceiptView
								receipt={walletReceipt}
								action={m.refresh()}
								success={m.u6_receipt_wallet_refreshed()}
							/>
						</div>
					{/if}
					{#if balanceState === 'loading'}
						<div class="p-4"><Skeleton lines={2} /></div>
					{:else if balanceState === 'unavailable'}
						<EmptyState
							tone="error"
							title={m.live_balance_unavailable()}
							description={m.dash_status_unavailable_hint()}
						/>
					{:else if balanceState === 'ready' && !data.balanceItems.length}
						<EmptyState title={m.no_data()} />
					{/if}
					{#if data.balanceItems.length}
						<table class="table table-sm">
							<thead>
								<tr>
									<th>{m.asset()}</th>
									<th class="num">{m.wallet_total_with_upol()}</th>
									<th class="num">{m.wallet_free()}</th>
									<th class="num">{m.wallet_upol()}</th>
								</tr>
							</thead>
							<tbody>
								{#each data.balanceItems as item (item.symbol)}
									<tr>
										<td class="font-medium">{item.symbol}</td>
										<td class="num">{fmtAmount(item.total)}</td>
										<td class="num">{fmtAmount(item.free)}</td>
										<td class="num" class:up={item.upol > 0} class:down={item.upol < 0}
											>{fmtAmount(item.upol)}</td
										>
									</tr>
								{/each}
							</tbody>
						</table>
					{/if}
				</Panel>
			{/if}

			<Panel title={m.trading_stats()} flush>
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.dashm_stats_scope()}</th>
							<th class="num">{m.avg_profit_rate()}</th>
							<th class="num">{m.avg_profit()}</th>
						</tr>
					</thead>
					<tbody>
						{#each [{ label: m.all_orders(), pct: data.allProfitPctMean, val: data.allProfitMean }, { label: m.closed_orders(), pct: data.doneProfitPctMean, val: data.doneProfitMean }] as row (row.label)}
							<tr>
								<td class="font-medium">{row.label}</td>
								<td class="num" class:up={row.pct > 0} class:down={row.pct < 0}
									>{statsLoaded ? signedPct(row.pct) : '-'}</td
								>
								<td class="num" class:up={row.val > 0} class:down={row.val < 0}
									>{statsLoaded ? signed(row.val, 2, moneyMax) : '-'}</td
								>
							</tr>
						{/each}
					</tbody>
				</table>
			</Panel>
		</div>

		<aside class="flex min-w-0 flex-col gap-4">
			{#if $acc.account && $acc.token}
				{#key JSON.stringify([$acc.url, $acc.account, $acc.token])}
					<Lifecycle />
				{/key}
			{/if}

			{#if data.env !== 'dry_run'}
				<PositionMode />
			{/if}

			<Panel title={m.system_info()}>
				<dl class="bb-dl">
					<dt>{m.run_env()}</dt>
					<dd>{envText || '-'}</dd>
					<dt>{m.timeframes()}</dt>
					<dd>
						{#if data.runTfs.length}
							<span class="flex flex-wrap gap-1"
								>{#each data.runTfs as tf (tf)}<span class="badge badge-soft badge-sm">{tf}</span
									>{/each}</span
							>
						{:else}-{/if}
					</dd>
					<dt>CPU</dt>
					<dd class={loadCls(data.cpuPct)}>{fmtAmount(data.cpuPct, 1, 1)}%</dd>
					<dt>RAM</dt>
					<dd class={loadCls(data.ramPct)}>{fmtAmount(data.ramPct, 1, 1)}%</dd>
					<dt>{m.last_active()}</dt>
					<dd>{fmtTime(data.lastProcess, $displayTimezone)}</dd>
					<dt>{m.start_time()}</dt>
					<dd>{fmtTime(data.botStartMs, $displayTimezone)}</dd>
				</dl>
			</Panel>
		</aside>
	</div>
</div>

<style>
	.join .btn.is-on {
		background: var(--bb-selected);
		border-color: var(--bb-link);
		color: var(--bb-link);
		font-weight: 600;
	}
	.bb-health {
		display: grid;
		grid-template-columns: repeat(auto-fit, minmax(11.5rem, 1fr));
		border: 1px solid var(--color-base-300);
		border-radius: var(--radius-box);
		background: var(--color-base-100);
		overflow: hidden;
	}
	.bb-health > a {
		display: flex;
		flex-direction: column;
		gap: 0.125rem;
		min-width: 0;
		padding: 0.5rem 0.875rem;
		/* 相邻单元之间各画一条 1px 线，换行后不会留下色块 */
		box-shadow:
			1px 0 0 var(--color-base-300),
			0 1px 0 var(--color-base-300);
		transition: background-color 150ms var(--bb-ease);
	}
	.bb-health > a:hover {
		background: var(--bb-hover);
	}
	.bb-dot {
		width: 0.4375rem;
		height: 0.4375rem;
		border-radius: 9999px;
		background: currentColor;
	}

	.bb-pending {
		display: flex;
		align-items: center;
		gap: 0.75rem;
		padding: 0.5rem 1rem;
		transition: background-color 150ms var(--bb-ease);
	}
	.bb-pending:hover {
		background: var(--bb-hover);
	}
</style>
