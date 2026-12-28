<script lang="ts">
	import { focusOnMount, tabKeys } from '$lib/ui/a11y';
	import { leverageText } from '$lib/dash/account-snapshot';
	import { displayTimezone } from '$lib/stores/timezone';
	import { getContext, onMount, untrack } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { registerFocusTarget } from '$lib/agent/uibus';
	import { pageSelection } from '$lib/agent/context';
	import { page } from '$app/state';
	import { goto } from '$app/navigation';
	import * as m from '$lib/paraglide/messages';
	import { getAccApi, postAccApi } from '$lib/netio';
	import { alerts } from '$lib/stores/alerts';
	import Modal from '$lib/kline/Modal.svelte';
	import { fmtTime as formatTime, parseInputTime, fmtDateStr } from '$lib/dateutil';
	import RefusedEntries from '$lib/dash/RefusedEntries.svelte';
	import SharedHistory from '$lib/dash/SharedHistory.svelte';
	import { InOutOrderDetail, ExgOrderDetail, ExgPositionDetail } from '$lib/order';
	import type { InOutOrder, BanExgOrder, Position } from '$lib/order';
	import TradeSummary from '$lib/order/TradeSummary.svelte';
	import { exitTagText } from '$lib/order/exit-tag';
	import type { OrderEvent } from '$lib/order/lifecycle';
	import { fmtAmount, getFirstValid, moneyDigits } from '$lib/common';
	import { fmtPct } from '$lib/format';
	import Icon from '$lib/Icon.svelte';
	import {
		EmptyState,
		PageHeader,
		Panel,
		Kpi,
		SideTag,
		EnvBadge,
		StatusBadge,
		Trunc,
		Pagination,
		Skeleton,
		DateTimeInput,
		Disclosure
	} from '$lib/ui';
	import { acc } from '$lib/dash/store';
	import { holdsRole } from '$lib/dash/roles';
	import { closeAmount } from '$lib/dash/close-amount';
	import { needsOrderRefresh, orderPageQuery, type OrderQuery } from '$lib/dash/order-query';
	import { watchDashboard } from '$lib/dash/events';
	import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import {
		diagnosticFailure,
		linkedOrderDiagnostics,
		readDiagnostics
	} from '$lib/dash/diagnostics';
	import { getOps, jobKey, remoteKey, runLiveAction, type JobControl } from '$lib/dash/ops';
	import OperationReceiptView from '$lib/dash/OperationReceipt.svelte';
	import {
		createReceiptSession,
		operationReceipt,
		type OperationReceipt
	} from '$lib/dash/operation-receipt';

	let tabName = $state('bot'); // bot/exchange/position，写入 URL 的 tab 参数
	// 仅用于呈现：区分请求中与空结果
	let fetching = $state(0);
	let banodList = $state<InOutOrder[]>([]);
	let botOrderState = $state<'loading' | 'ready' | 'error'>('loading');
	let orderFailure = $state<'permission' | 'offline' | 'failure'>();
	let exgodList = $state<BanExgOrder[]>([]);
	let exgposList = $state<Position[]>([]);
	let pageSize = $state(15);
	let limitSize = $state(30);
	let currentPage = $state(1);
	// 提交筛选（第 1 页查询）时递增，驱动交易汇总重新加载
	let summaryRev = $state(0);
	let showOdDetail = $state(false);
	let showExOdDetail = $state(false);
	let showExgPosDetail = $state(false);
	let showOpenOrder = $state(false);
	let showCloseExg = $state(false);
	let openingOd = $state(false);
	let closeSubmitting = $state(false);
	const receiptSession = createReceiptSession();
	let profitReceipt = $state<OperationReceipt>();
	let updatedOrders = $state(0);
	let entryReceipt = $state<{ result: OperationReceipt; target: string }>();
	let botCloseReceipt = $state<{ result: OperationReceipt; id: string }>();
	let positionCloseReceipt = $state<{ result: OperationReceipt; symbol: string; side?: string }>();
	let botCloseInTable = $derived(
		banodList.some((order) => String(order.id) === botCloseReceipt?.id)
	);
	let positionCloseInTable = $derived(
		exgposList.some(
			(pos) =>
				pos.symbol === positionCloseReceipt?.symbol && pos.side === positionCloseReceipt?.side
		)
	);
	let closeRequest = 0;
	let showCloseReview = $state(false);
	let closeReview = $state.raw<{
		account: typeof $acc;
		target:
			| { source: 'bot'; orderId: string }
			| {
					source: 'position';
					symbol: string;
					side?: string;
					amount?: number;
					orderType?: string;
					price?: number;
			  };
		items?: {
			order_id?: string;
			symbol: string;
			side: string;
			quantity: number | null;
			notional: number | null;
			pnl: number | null;
			currency?: string;
			price_currency?: string;
			quantity_unit?: string;
		}[];
		error?: string;
	}>();
	let privateData = $state<'loading' | 'hub' | 'ready' | 'error'>('loading');
	let privateRetry = $state(0);
	let detailExchange = $state('');
	let summaryShared = $state(false);
	let lifecycleShared = $state(false);
	let selectedOrder = $state<InOutOrder | null>(null);
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({
			selection: selectedOrder ? pageSelection('order', selectedOrder.id) : undefined
		});
		return () => setAgentContext?.({});
	});
	// The assistant can point at one order; it opens the detail, nothing else.
	$effect(() =>
		registerFocusTarget('order', async (id) => {
			if (!/^[1-9]\d{0,17}$/.test(id) || !$acc.token) return false;
			const response = await getAccApi('/agent/order', { id });
			if (response.code !== 200 || !response.id) return false;
			selectedOrder = response as unknown as InOutOrder;
			showOdDetail = true;
			return true;
		})
	);
	let selectedExgOrder = $state<BanExgOrder | null>(null);
	let selectedExgPos = $state<Position | null>(null);
	// Cursors of the bot order pages seen so far: pageCursors[n - 1] opens page n (the first is empty).
	let pageCursors = $state.raw<string[]>(['']);
	let orderRequest = 0;
	let pendingOrders: Promise<unknown> | undefined;
	let botQuery: OrderQuery | undefined;
	let dashboardAccount: typeof $acc | undefined;
	const linked = $derived(readDiagnostics(page.url.searchParams));
	// tab 等无关参数变化时诊断上下文不变，用稳定的键避免筛选被重置或详情被重复打开
	const linkedKey = $derived(JSON.stringify(linked));
	const linkedOrderId = $derived(linked.order_id);
	const urlTab = $derived(typeof window === 'undefined' ? null : page.url.searchParams.get('tab'));
	const tabs = $derived([
		{ name: 'bot', label: m.bot_orders() },
		...($acc.env !== 'dry_run'
			? [
					{ name: 'exchange', label: m.exchange_orders() },
					{ name: 'position', label: m.exchange_positions() }
				]
			: [])
	]);
	// 订单状态：未入场、部分入场、完全入场、部分出场、完全出场、已删除
	const orderStatus = [
		{ label: m.no_enter, badge: 'badge-warning' },
		{ label: m.part_enter, badge: 'badge-warning' },
		{ label: m.full_enter, badge: 'badge-success' },
		{ label: m.part_exit, badge: 'badge-info' },
		{ label: m.full_exit, badge: '' },
		{ label: m.deleted, badge: 'badge-error' }
	];

	let search = $state({
		status: '',
		symbols: '',
		dirt: '',
		strategy: '',
		startMs: '',
		stopMs: ''
	});

	// closing and repricing need the trade role; manual entry also needs the server's remote controls (can_write)
	const canTrade = $derived(holdsRole($acc.role, 'trade'));
	let canWrite = $state(false);
	let entryJobs = $state<JobControl[]>([]);
	let selectedJob = $state('');
	let entryJob = $derived(entryJobs.find((job) => jobKey(job) === selectedJob));
	let entrySide = $state('long');
	let entryType = $state('market');
	let entryCost = $state<number | undefined>();
	let entryLimit = $state<number | undefined>();
	let entryStopLoss = $state<number | undefined>();
	let entryReview = $state(false);
	let entryAttempt: { body: string; key: string } | undefined;

	let closeExgPos = $state({
		symbol: '',
		side: '',
		initAmount: 0,
		amount: 0,
		percent: 100,
		orderType: 'market',
		price: undefined as number | undefined
	});

	function getQuoteCode(symbol: string) {
		const arr = symbol.split('/');
		if (arr.length !== 2) return '';
		let quote = arr[1];
		quote = quote.split('.')[0];
		return quote.split(':')[0];
	}

	async function loadLifecycle(id: number) {
		const account = $acc;
		const events: OrderEvent[] = [];
		let cursor: string | undefined;
		do {
			const result = await getAccApi('/order_lifecycle', { order_id: id, limit: 200, cursor });
			if (account !== $acc) return [];
			if (result.code !== 200) throw new Error(result.msg);
			events.push(...(result.events ?? []));
			lifecycleShared = !!result.history_shared_across_accounts;
			cursor = result.next_cursor || undefined;
		} while (cursor);
		return events;
	}

	async function loadTradeSummary() {
		const startMs = parseInputTime(search.startMs);
		const stopMs = parseInputTime(search.stopMs);
		if (Number.isNaN(startMs) || Number.isNaN(stopMs))
			return { code: 400, msg: m.invalid_input_time() };
		const summary = await getAccApi('/trade_summary', {
			symbols: search.symbols
				? search.symbols
						.split(',')
						.map((symbol) => symbol.trim())
						.filter(Boolean)
				: undefined,
			strategy: search.strategy || undefined,
			side: search.dirt || undefined,
			start_ms: startMs || undefined,
			end_ms: stopMs || undefined
		});
		summaryShared = !!summary.history_shared_across_accounts;
		return summary;
	}

	async function loadData(page: number) {
		if (tabName !== 'bot' && privateData !== 'ready') return;
		const startMs = parseInputTime(search.startMs);
		const stopMs = parseInputTime(search.stopMs);
		if (Number.isNaN(startMs) || Number.isNaN(stopMs)) {
			alerts.error(m.invalid_input_time());
			return;
		}
		const filter = { start_ms: startMs || undefined, side: search.dirt || undefined };
		let data: OrderQuery;
		if (tabName === 'bot') {
			const cursor = pageCursors[page - 1];
			if (cursor === undefined) return;
			const draft = {
				...filter,
				stop_ms: stopMs || undefined,
				status: search.status || undefined,
				symbol: search.symbols || undefined,
				strategy: search.strategy || undefined
			};
			data = orderPageQuery(botQuery, draft, page, pageSize, cursor);
		} else if (tabName === 'exchange') {
			// exchange和position必须传symbols
			if (!search.symbols) {
				alerts.error(m.symbol_required());
				return;
			}
			data = { ...filter, symbol: search.symbols, limit: limitSize };
		} else {
			data = { symbols: search.symbols || undefined };
		}
		if (tabName === 'bot' && page === 1) summaryRev++;
		await fetchOrders(page, data);
	}

	async function fetchOrders(page: number, data: OrderQuery, isCurrent = () => true) {
		const account = $acc;
		const request = ++orderRequest;
		const tab = tabName;
		const path =
			{ bot: '/orders', exchange: '/exchange_orders', position: '/exchange_positions' }[tabName] ??
			'/orders';
		const pending = getAccApi(path, data);
		pendingOrders = pending;
		let rsp: Awaited<typeof pending>;
		fetching++;
		try {
			rsp = await pending;
		} finally {
			fetching--;
			if (pendingOrders === pending) pendingOrders = undefined;
		}
		if (!isCurrent() || account !== $acc || request !== orderRequest || tab !== tabName) return;
		if (tabName === 'bot') {
			botOrderState = rsp.code === 200 ? 'ready' : 'error';
			orderFailure = rsp.code === 200 ? undefined : diagnosticFailure(rsp.code, rsp.msg);
		}
		if (rsp.code !== 200) {
			// an empty exchange table must not read as "no positions" when the request failed
			if (tab !== 'bot') alerts.error(rsp.msg || m.load_orders_failed());
			return;
		}
		let res = rsp.items ?? [];

		if (tabName === 'bot') {
			if (res.length === 0 && page > currentPage) return;
			currentPage = page;
			botQuery = data;
			banodList = res;
			pageCursors = [...pageCursors.slice(0, page), ...(rsp.next_cursor ? [rsp.next_cursor] : [])];
		} else if (tabName === 'exchange') {
			exgodList = res;
		} else {
			exgposList = res;
		}
	}

	async function refreshBotOrders(isCurrent: () => boolean) {
		if (tabName !== 'bot') return;
		while (pendingOrders && isCurrent() && tabName === 'bot') {
			await pendingOrders.catch(() => {});
		}
		if (isCurrent() && tabName === 'bot') {
			await fetchOrders(currentPage, botQuery ?? { limit: pageSize }, isCurrent);
		}
	}

	async function previewClose(target: NonNullable<typeof closeReview>['target']) {
		if (!canTrade || closeSubmitting) return;
		const account = $acc;
		const isCurrent = receiptSession.capture();
		const request = ++closeRequest;
		if (target.source === 'bot') botCloseReceipt = undefined;
		else positionCloseReceipt = undefined;
		closeReview = { account, target };
		showCloseReview = true;
		const rsp = await getAccApi('/close_preview', {
			source: target.source,
			...(target.source === 'bot'
				? { order_id: target.orderId }
				: { symbol: target.symbol, side: target.side, amount: target.amount })
		});
		if (!isCurrent() || request !== closeRequest || account !== $acc || !showCloseReview) return;
		closeReview =
			rsp.code === 200 && rsp.account === account.account && Array.isArray(rsp.items)
				? { account, target, items: rsp.items }
				: {
						account,
						target,
						error:
							rsp.code === 401 || rsp.code === 403
								? m.u6_receipt_forbidden()
								: m.wp16_preview_unavailable()
					};
	}

	async function submitClose() {
		const review = closeReview;
		if (!canTrade || closeSubmitting || !review?.items?.length || review.account !== $acc) return;
		const target = review.target;
		const source = target.source;
		const body =
			target.source === 'bot'
				? { order_id: target.orderId }
				: {
						symbol: target.symbol,
						side: target.side,
						amount: target.amount,
						order_type: target.orderType,
						price: target.price
					};
		const isCurrent = receiptSession.capture();
		closeSubmitting = true;
		try {
			const rsp = await postAccApi(source === 'bot' ? '/exit_order' : '/close_exg_pos', body);
			if (!isCurrent() || review.account !== $acc) return;
			showCloseReview = false;
			const result = operationReceipt(rsp, true);
			if (target.source === 'bot') botCloseReceipt = { result, id: target.orderId };
			else positionCloseReceipt = { result, symbol: target.symbol, side: target.side };
			if (rsp.code !== 200) return;
			if (source === 'position') showCloseExg = false;
			// the drawer still shows the order as it was before the close: leave it, the receipt stays on the page
			else if (result.status === 'success') showOdDetail = false;
			await loadData(1);
		} finally {
			closeSubmitting = false;
		}
	}

	function onPosAmountChg(percent: number) {
		closeExgPos.amount = closeAmount(closeExgPos.initAmount, percent);
	}

	function showOrder(idx: number) {
		if (tabName === 'bot') {
			selectedOrder = banodList[idx];
			showOdDetail = true;
		} else if (tabName === 'exchange') {
			selectedExgOrder = exgodList[idx];
			showExOdDetail = true;
		} else if (tabName === 'position') {
			selectedExgPos = exgposList[idx];
			showExgPosDetail = true;
		}
	}

	function clickCloseExgPos(index: number) {
		openClosePos(exgposList[index]);
	}

	function openClosePos(item: Position) {
		closeExgPos = {
			symbol: item.symbol,
			amount: item.contracts,
			side: item.side,
			initAmount: item.contracts,
			percent: 100,
			orderType: 'market',
			price: undefined
		};
		showCloseExg = true;
	}

	function openEntryForm() {
		entryReceipt = undefined;
		selectedJob = entryJobs[0] ? jobKey(entryJobs[0]) : '';
		entryReview = false;
		showOpenOrder = true;
	}

	async function doOpenOrder() {
		if (openingOd || !canWrite || !entryReview || !entryJob || !entryCost) return;
		const { pair, strategy, tf } = entryJob;
		const isCurrent = receiptSession.capture();
		const data = {
			pair,
			strategy,
			tf,
			side: entrySide,
			cost: entryCost,
			limit: entryType === 'limit' ? entryLimit : undefined,
			stop_loss: entryStopLoss,
			confirm: true
		};
		const body = JSON.stringify([$acc.url, $acc.account, data]);
		if (entryAttempt?.body !== body) entryAttempt = { body, key: remoteKey() };
		openingOd = true;
		try {
			const rsp = await runLiveAction('force_enter', data, entryAttempt.key);
			if (!isCurrent()) return;
			entryReceipt = { result: operationReceipt(rsp), target: `${pair} · ${tf} · ${strategy}` };
			// a refusal placed nothing and its answer is kept under the key: the next submit is a new request
			if (rsp.code === 400) entryAttempt = undefined;
			if (rsp.code !== 200) return;
			entryAttempt = undefined;
			entryCost = undefined;
			entryLimit = undefined;
			entryStopLoss = undefined;
			showOpenOrder = false;
			await loadData(1);
		} finally {
			openingOd = false;
		}
	}

	async function clickCalcProfits() {
		const isCurrent = receiptSession.capture();
		const rsp = await postAccApi('/calc_profits', {});
		if (!isCurrent()) return;
		profitReceipt = operationReceipt(rsp);
		updatedOrders = Number.isSafeInteger(rsp.num) && rsp.num >= 0 ? rsp.num : 0;
		if (rsp.code === 200) await loadData(currentPage);
	}

	function applyTab(name: string) {
		if (name === tabName) return;
		tabName = name;
		// 从其他 tab 回到机器人订单且列表尚未就绪时补一次加载
		if (name === 'bot' && botOrderState !== 'ready' && $acc.token) void loadData(1);
	}

	function setTab(name: string) {
		applyTab(name);
		const url = new URL(page.url.href);
		if (name === 'bot') url.searchParams.delete('tab');
		else url.searchParams.set('tab', name);
		// 同一路由内只换查询参数：不新增历史记录，不重置滚动与焦点
		void goto(url, { replace: true, reset: false });
	}

	// 深链与前进后退：URL 的 tab 参数决定当前 tab；模拟盘只有机器人订单
	$effect(() => {
		const next =
			(urlTab === 'exchange' || urlTab === 'position') && $acc.env !== 'dry_run' ? urlTab : 'bot';
		untrack(() => applyTab(next));
	});

	function submitSearch() {
		if (tabName !== 'bot' && !search.symbols) {
			alerts.error(m.symbol_required());
			return;
		}
		void loadData(1);
	}

	// 深链带入的毫秒时间戳转成显示时区下的 DateTimeInput 值
	function deepLinkTime(ms: number) {
		return fmtDateStr(ms, 'YYYY-MM-DD[T]HH:mm:ss', $displayTimezone);
	}

	const marginModeLabel = (mode: string | undefined) =>
		mode === 'cross' || mode === 'crossed'
			? m.margin_cross()
			: mode === 'isolated'
				? m.isolated()
				: mode || '-';
	const liqNear = (pos: Position) => {
		const liq = Number(pos.liquidationPrice);
		const mark = Number(pos.markPrice);
		return liq > 0 && mark > 0 && Math.abs(mark - liq) / mark < 0.1;
	};
	const posNotional = $derived(
		exgposList.reduce((sum, pos) => sum + Math.abs(Number(pos.notional) || 0), 0)
	);
	const posPnl = $derived(
		exgposList.reduce((sum, pos) => sum + (Number(pos.unrealizedPnl) || 0), 0)
	);
	const topShare = $derived(
		posNotional > 0
			? Math.max(...exgposList.map((pos) => Math.abs(Number(pos.notional) || 0))) / posNotional
			: null
	);

	function fmtTime(ts: number) {
		return formatTime(ts, $displayTimezone);
	}

	function trend(value: number | undefined | null) {
		return !value ? '' : value > 0 ? 'up' : 'down';
	}

	$effect(() => {
		void linkedKey;
		const context = untrack(() => linked);
		untrack(() => {
			search.symbols = context.pair ?? '';
			search.strategy = context.strategy ?? '';
			search.startMs = context.start_ms ? deepLinkTime(context.start_ms) : '';
			search.stopMs = context.end_ms ? deepLinkTime(context.end_ms) : '';
			botQuery = undefined;
			if ($acc.token && tabName === 'bot') void loadData(1);
		});
	});

	$effect(() => {
		const id = linkedOrderId;
		const account = $acc;
		if (!id || !/^[1-9]\d*$/.test(id) || !account.token) return;
		let current = true;
		void getAccApi('/agent/order', { id }).then((response) => {
			if (!current) return;
			if (response.code === 200 && response.id) {
				selectedOrder = response as unknown as InOutOrder;
				showOdDetail = true;
			} else {
				alerts.error(m.agent_order_missing());
			}
		});
		return () => {
			current = false;
		};
	});

	$effect(() => {
		const tab = tabName;
		const account = $acc;
		void privateRetry;
		privateData = 'loading';
		if (tab === 'bot' || !account.token || account.env === 'dry_run') return;
		let current = true;
		void checkPrivateData();
		return () => {
			current = false;
		};

		async function checkPrivateData() {
			let rsp = await getAccApi('/private_exchange_data');
			if (!current) return;
			if (rsp.code === 404) {
				rsp = await getAccApi('/exec_status');
				if (!current) return;
				privateData =
					rsp.code === 200 && rsp.mode === 'hub'
						? 'hub'
						: rsp.code === 200 || rsp.code === 404
							? 'ready'
							: 'error';
			} else {
				privateData = rsp.code !== 200 ? 'error' : rsp.hub_credentials_required ? 'hub' : 'ready';
			}
			if (tab === 'position' && privateData === 'ready') void loadData(1);
		}
	});

	$effect(() => {
		if (!showOdDetail || !selectedOrder || !$acc.token) return;
		const symbol = selectedOrder.symbol;
		detailExchange = '';
		let current = true;
		void untrack(() => getAccApi('/exs_map')).then((rsp) => {
			if (current && rsp.code === 200) detailExchange = rsp.symbols?.[symbol]?.venue ?? '';
		});
		return () => {
			current = false;
		};
	});

	onMount(() => {
		const unsubscribeReceipts = acc.subscribe((account) => {
			if (!receiptSession.select(account)) return;
			profitReceipt = entryReceipt = botCloseReceipt = positionCloseReceipt = undefined;
			canWrite = false;
			entryAttempt = undefined;
			entryCost = entryLimit = entryStopLoss = undefined;
			showOpenOrder = showCloseReview = showCloseExg = false;
			closeReview = undefined;
		});
		const stop = watchDashboard(['orders', 'jobs'], async (changed, isCurrent) => {
			// the first run only records the account: resetting there would drop the deep link's filtered request
			const first = dashboardAccount === undefined;
			if (first) dashboardAccount = $acc;
			if (dashboardAccount !== $acc) {
				dashboardAccount = $acc;
				orderRequest++;
				pendingOrders = undefined;
				botQuery = undefined;
				currentPage = 1;
				pageCursors = [''];
				banodList = [];
				botOrderState = 'loading';
				exgodList = [];
				exgposList = [];
				canWrite = false;
				entryJobs = [];
				closeRequest++;
				closeReview = undefined;
				showOpenOrder =
					showOdDetail =
					showExOdDetail =
					showExgPosDetail =
					showCloseExg =
					showCloseReview =
						false;
			}
			await Promise.all([
				changed.has('orders') && needsOrderRefresh(first, !!pendingOrders || !!botQuery)
					? refreshBotOrders(isCurrent)
					: undefined,
				changed.has('jobs')
					? getOps().then((rsp) => {
							if (!isCurrent()) return;
							canWrite = rsp.code === 200 && rsp.can_write === true;
							entryJobs =
								rsp.code === 200
									? (rsp.jobs as JobControl[])
											.filter((job) => job.enabled)
											.sort((a, b) => jobKey(a).localeCompare(jobKey(b)))
									: [];
						})
					: undefined
			]);
		});
		return () => {
			orderRequest++;
			receiptSession.select();
			unsubscribeReceipts();
			stop();
		};
	});

	// one-way accounts report no position side (or BOTH): a buy opens a long or closes a short
	function exgOrderSide(order: { positionSide: string; side: string; reduceOnly: boolean }) {
		const position = order.positionSide.toLowerCase();
		if (position === 'long' || position === 'short') return position;
		return (order.side.toLowerCase() === 'buy') !== order.reduceOnly ? 'long' : 'short';
	}
</script>

{#snippet orderActions(order: InOutOrder)}
	{#if botCloseReceipt?.id === String(order.id)}
		<div class="min-w-0 flex-1">
			<OperationReceiptView
				receipt={botCloseReceipt?.result}
				action={m.close_order()}
				target={`#${order.id}`}
			/>
		</div>
	{/if}
	{#if canTrade && order.status < 4}
		<button
			type="button"
			class="btn btn-sm btn-outline btn-error bb-tap ml-auto"
			onclick={() => previewClose({ source: 'bot', orderId: order.id.toString() })}
		>
			{m.close_order()}
		</button>
	{/if}
{/snippet}

{#snippet positionActions(pos: Position)}
	<button
		type="button"
		class="btn btn-sm btn-outline btn-error bb-tap ml-auto"
		onclick={() => openClosePos(pos)}
	>
		{m.close_position()}
	</button>
{/snippet}

{#snippet skeletonRows()}
	<Skeleton variant="rows" rows={4} cols={6} />
{/snippet}

{#snippet pnlCell(order: InOutOrder)}
	<div class={trend(order.profit)}>
		{fmtAmount(order.profit, Math.max(4, moneyDigits(order.info?.Ledger?.currency)), 2)}
	</div>
	<div class="text-xs {trend(order.profit_rate)}">
		{fmtPct(order.profit_rate, 2, { sign: true })}
		<span class="bb-subtle">{order.info?.Ledger?.currency ?? ''}</span>
	</div>
{/snippet}

<!-- 主体内容 -->
<div class="bb-page">
	<PageHeader title={m.order()}>
		{#snippet actions()}
			{#if tabName === 'bot' || privateData === 'ready'}
				{#if tabName === 'bot' && canTrade}
					<button
						type="button"
						class="btn btn-sm btn-outline btn-error bb-tap mr-3"
						onclick={() => previewClose({ source: 'bot', orderId: 'all' })}
					>
						{m.dashm_close_all()}
					</button>
					<button type="button" class="btn btn-sm" onclick={clickCalcProfits}>
						{m.update_profits()}
					</button>
					{#if canWrite && entryJobs.length > 0}
						<button type="button" class="btn btn-sm btn-primary" onclick={openEntryForm}>
							<Icon name="plus" class="size-4" />{m.open_order()}
						</button>
					{/if}
				{:else if tabName === 'position' && canTrade}
					<button
						type="button"
						class="btn btn-sm btn-outline btn-error bb-tap"
						onclick={() => previewClose({ source: 'position', symbol: 'all' })}
					>
						{m.dashm_close_all()}
					</button>
				{/if}
			{/if}
		{/snippet}
		<div class="flex flex-col gap-2">
			<DiagnosticLinks
				current="order"
				selection={{
					pair: search.symbols || undefined,
					strategy: search.strategy || undefined,
					start_ms: parseInputTime(search.startMs) || undefined,
					end_ms: parseInputTime(search.stopMs) || undefined
				}}
			/>
			<div class="tabs tabs-border" role="tablist" use:tabKeys>
				{#each tabs as tab (tab.name)}
					<button
						type="button"
						role="tab"
						class="tab"
						class:tab-active={tabName === tab.name}
						aria-selected={tabName === tab.name}
						onclick={() => setTab(tab.name)}
					>
						{tab.label}
					</button>
				{/each}
			</div>
		</div>
	</PageHeader>

	{#if tabName === 'bot'}
		{#if profitReceipt || (!showOpenOrder && entryReceipt) || (botCloseReceipt && !botCloseInTable)}
			<div class="flex flex-col gap-1">
				<OperationReceiptView
					receipt={profitReceipt}
					action={m.update_profits()}
					success={m.updated_orders({ num: updatedOrders })}
				/>
				<OperationReceiptView
					receipt={showOpenOrder ? undefined : entryReceipt?.result}
					action={m.open_order()}
					target={entryReceipt?.target}
					success={m.live_entry_submitted()}
				/>
				{#if botCloseReceipt && !botCloseInTable}
					<OperationReceiptView
						receipt={botCloseReceipt.result}
						action={botCloseReceipt.id === 'all' ? m.dashm_close_all() : m.close_order()}
						target={botCloseReceipt.id === 'all' ? undefined : `#${botCloseReceipt.id}`}
					/>
				{/if}
			</div>
		{/if}
	{:else if tabName === 'position' && positionCloseReceipt && !showCloseExg && !positionCloseInTable}
		<OperationReceiptView
			receipt={positionCloseReceipt.result}
			action={positionCloseReceipt.symbol === 'all' ? m.dashm_close_all() : m.close_position()}
			target={positionCloseReceipt.symbol === 'all'
				? undefined
				: `${positionCloseReceipt.symbol} · ${positionCloseReceipt.side === 'short' ? m.short() : m.long()}`}
		/>
	{/if}

	{#if tabName !== 'bot' && privateData !== 'ready'}
		{#if privateData === 'hub'}
			<Panel
				><EmptyState
					icon="shield"
					title={m.wp15_hub_credentials_title()}
					description={m.exec_hub_credentials()}
				/></Panel
			>
		{:else if privateData === 'error'}
			<Panel>
				<EmptyState tone="error" icon="alert" title={m.wp16_private_data_unavailable()}>
					<button type="button" class="btn btn-sm" onclick={() => privateRetry++}
						>{m.refresh()}</button
					>
				</EmptyState>
			</Panel>
		{:else if $acc.env !== 'dry_run'}
			<Skeleton variant="lines" lines={3} />
		{/if}
	{/if}

	{#if tabName === 'bot'}
		<SharedHistory
			show={summaryShared ||
				lifecycleShared ||
				banodList.some((od) => od.history_shared_across_accounts)}
		/>
		<Panel title={m.bot_orders()} flush>
			{#snippet toolbar()}
				<form
					class="bb-toolbar"
					aria-label={m.dashm_order_filters()}
					onsubmit={(event) => {
						event.preventDefault();
						submitSearch();
					}}
				>
					<select
						class="select select-sm w-28"
						aria-label={m.status()}
						bind:value={search.status}
						onchange={() => loadData(1)}
					>
						<option value="">{m.status()}: {m.all()}</option>
						<option value="wait">{m.pos_empty()}</option>
						<option value="open">{m.pos_opened()}</option>
						<option value="his">{m.closed()}</option>
					</select>
					<select
						class="select select-sm w-28"
						aria-label={m.side()}
						bind:value={search.dirt}
						onchange={() => loadData(1)}
					>
						<option value="">{m.side()}: {m.all()}</option>
						<option value="long">{m.long()}</option>
						<option value="short">{m.short()}</option>
					</select>
					<input
						type="text"
						class="input input-sm w-32"
						placeholder={m.strategy()}
						aria-label={m.strategy()}
						bind:value={search.strategy}
					/>
					<input
						type="text"
						class="input input-sm w-32"
						placeholder={m.symbol()}
						aria-label={m.symbol()}
						bind:value={search.symbols}
					/>
					<DateTimeInput
						class="input-sm w-44"
						placeholder={m.start_time()}
						aria-label={m.start_time()}
						bind:value={search.startMs}
					/>
					<DateTimeInput
						class="input-sm w-44"
						placeholder={m.end_time()}
						aria-label={m.end_time()}
						bind:value={search.stopMs}
					/>
					<button
						type="submit"
						class="btn btn-ghost btn-sm btn-square"
						aria-label={m.search()}
						title={m.search()}
					>
						<Icon name="search" class="size-4" />
					</button>
				</form>
			{/snippet}

			{#if banodList.length}
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.pair()}</th>
							<th>{m.status()}</th>
							<th class="num sm:hidden">{m.profit()}</th>
							<th title={$displayTimezone}>{m.enter_time()}</th>
							<th class="num">{m.enter_price()}</th>
							<th class="num">{m.amount()}</th>
							<th title={$displayTimezone}>{m.exit_time()}</th>
							<th class="num max-sm:hidden">{m.profit()} / {m.profit_rate()}</th>
							<th class="bb-sticky-end w-0"><span class="sr-only">{m.actions()}</span></th>
						</tr>
					</thead>
					<tbody>
						{#each banodList as order, i (order.id)}
							{@const status = orderStatus[order.status]}
							<tr class="cursor-pointer" onclick={() => showOrder(i)}>
								<td>
									<div class="flex items-baseline gap-x-2 whitespace-nowrap max-sm:flex-wrap">
										<span class="font-medium">{order.symbol}</span>
										<span class="text-xs bb-muted"
											>{order.short ? m.short() : m.long()} {leverageText(order.leverage)}</span
										>
									</div>
									<div
										class="flex max-w-72 gap-x-1.5 text-xs bb-subtle max-sm:max-w-44"
										title={`#${order.id} · ${order.timeframe} · ${order.strategy}`}
									>
										<span class="shrink-0">#{order.id}</span>
										<span class="shrink-0">{order.timeframe}</span>
										<span class="min-w-0 truncate">{order.strategy}</span>
									</div>
								</td>
								<td>
									{#if status}<span
											class="badge badge-soft badge-sm whitespace-nowrap {status.badge}"
											>{status.label()}</span
										>{:else}{order.status}{/if}
								</td>
								<!-- 手机宽度下盈亏紧跟状态列，不必横向滚动 -->
								<td class="num sm:hidden">{@render pnlCell(order)}</td>
								<td>
									<div class="whitespace-nowrap">
										{fmtTime(
											getFirstValid([
												order.enter?.update_at,
												order.enter?.create_at,
												order.enter_at
											])
										)}
									</div>
									<div class="max-w-44 truncate text-xs bb-subtle" title={order.enter_tag}>
										{order.enter_tag || '-'}
									</div>
								</td>
								<td class="num"
									>{fmtAmount(
										getFirstValid([order.enter?.average, order.enter?.price, order.init_price])
									)}</td
								>
								<td class="num">{fmtAmount(getFirstValid([order.enter?.amount, 0]))}</td>
								<td>
									<div class="whitespace-nowrap">
										{fmtTime(
											getFirstValid([order.exit?.update_at, order.exit?.create_at, order.exit_at])
										)}
									</div>
									{#if order.exit_tag}<div
											class="max-w-44 truncate text-xs bb-subtle"
											title={exitTagText(order.exit_tag)}
										>
											{exitTagText(order.exit_tag)}
										</div>{/if}
								</td>
								<td class="num max-sm:hidden">{@render pnlCell(order)}</td>
								<td
									class="bb-sticky-end cursor-default text-right"
									onclick={(event) => event.stopPropagation()}
								>
									<div class="bb-actions2">
										<button type="button" class="btn btn-ghost btn-xs" onclick={() => showOrder(i)}>
											{m.details()}
										</button>
										{#if canTrade && order.status < 4}
											<button
												type="button"
												class="btn btn-ghost btn-xs text-error"
												onclick={() =>
													previewClose({ source: 'bot', orderId: order.id.toString() })}
											>
												{m.close_order()}
											</button>
										{:else}
											<span aria-hidden="true"></span>
										{/if}
									</div>
									{#if botCloseReceipt?.id === String(order.id)}
										<div class="min-w-48 text-left">
											<OperationReceiptView
												receipt={botCloseReceipt?.result}
												action={m.close_order()}
											/>
										</div>
									{/if}
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			{:else if botOrderState === 'loading'}
				{@render skeletonRows()}
			{:else if orderFailure}
				<div class="px-4 py-6"><DiagnosticError state={orderFailure} /></div>
			{:else}
				<EmptyState
					icon="number-list"
					title={m.dashm_orders_empty_title()}
					description={m.dashm_orders_empty_desc()}
				/>
			{/if}

			{#snippet footer()}
				<div class="flex flex-wrap items-center gap-2">
					<Pagination
						dense
						page={currentPage}
						{pageSize}
						pageSizes={[10, 15, 20, 30, 50]}
						nextDisabled={pageCursors[currentPage] === undefined}
						onpage={(p) => loadData(p)}
						onsize={(n) => {
							pageSize = n;
							void loadData(1);
						}}
					/>
					{#if fetching}<span
							class="loading loading-spinner loading-xs bb-subtle"
							aria-hidden="true"
						></span>{/if}
				</div>
			{/snippet}
		</Panel>

		<Disclosure variant="panel" open storageKey="order-summary" title={m.order_diagnostics()}>
			<!-- the summary follows page 1 loads (summaryRev): mounting it earlier would ask for it again -->
			{#if summaryRev}
				{#key JSON.stringify([$acc.account, $acc.url, summaryRev])}
					<TradeSummary auto request={loadTradeSummary} />
				{/key}
			{/if}
		</Disclosure>
		<RefusedEntries />
	{:else if tabName === 'exchange' && $acc.env !== 'dry_run' && privateData === 'ready'}
		<Panel title={m.exchange_orders()} count={exgodList.length || undefined} flush>
			{#snippet toolbar()}
				<form
					class="bb-toolbar"
					aria-label={m.dashm_order_filters()}
					onsubmit={(event) => {
						event.preventDefault();
						submitSearch();
					}}
				>
					<select class="select select-sm w-28" aria-label={m.side()} bind:value={search.dirt}>
						<option value="">{m.side()}: {m.all()}</option>
						<option value="long">{m.long()}</option>
						<option value="short">{m.short()}</option>
					</select>
					<input
						type="text"
						class="input input-sm w-36"
						placeholder={m.symbol()}
						aria-label={m.symbol()}
						bind:value={search.symbols}
						required
					/>
					<DateTimeInput
						class="input-sm w-44"
						placeholder={m.start_time()}
						aria-label={m.start_time()}
						bind:value={search.startMs}
					/>
					<input
						type="number"
						min="1"
						max="500"
						class="input input-sm w-24"
						placeholder={m.limit()}
						aria-label={m.limit()}
						title={m.limit()}
						bind:value={limitSize}
					/>
					<button type="submit" class="btn btn-sm" disabled={fetching > 0}>
						{#if fetching}
							<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
						{:else}
							<Icon name="search" class="size-4" />
						{/if}
						{m.search()}
					</button>
				</form>
			{/snippet}

			{#if exgodList.length}
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.order_id()}</th>
							<th>{m.client_id()}</th>
							<th>{m.pair()}</th>
							<th>{m.time()}</th>
							<th>{m.side()}</th>
							<th>{m.position_type()}</th>
							<th class="num">{m.price()}</th>
							<th class="num">{m.amount()}</th>
							<th>{m.status()}</th>
							<th class="bb-sticky-end w-0"><span class="sr-only">{m.actions()}</span></th>
						</tr>
					</thead>
					<tbody>
						{#each exgodList as order, i (i)}
							<tr class="cursor-pointer" onclick={() => showOrder(i)}>
								<td><Trunc text={order.id} mono max="10rem" /></td>
								<td><Trunc text={order.clientOrderId} mono max="14rem" /></td>
								<td class="font-medium whitespace-nowrap">{order.symbol}</td>
								<td class="whitespace-nowrap">{fmtTime(order.timestamp)}</td>
								<td><SideTag compact side={exgOrderSide(order)} /></td>
								<td>{order.reduceOnly ? m.close_position() : m.open_position()}</td>
								<td class="num">{fmtAmount(order.average || order.price || null)}</td>
								<td class="num">{fmtAmount(order.amount)}</td>
								<td><StatusBadge status={order.status} size="xs" /></td>
								<td
									class="bb-sticky-end cursor-default text-right"
									onclick={(event) => event.stopPropagation()}
								>
									<div class="bb-actions2">
										<button type="button" class="btn btn-ghost btn-xs" onclick={() => showOrder(i)}>
											{m.details()}
										</button>
										<span aria-hidden="true"></span>
									</div>
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			{:else if fetching}
				{@render skeletonRows()}
			{:else}
				<EmptyState
					icon="search"
					title={m.dashm_exg_hint_title()}
					description={m.dashm_exg_hint_desc()}
				/>
			{/if}
		</Panel>
	{:else if tabName === 'position' && $acc.env !== 'dry_run' && privateData === 'ready'}
		<Panel title={m.exchange_positions()} count={exgposList.length || undefined} flush>
			{#snippet actions()}
				<button
					type="button"
					class="btn btn-ghost btn-sm"
					disabled={fetching > 0}
					onclick={() => loadData(1)}
				>
					{#if fetching}
						<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
					{:else}
						<Icon name="refresh" class="size-4" />
					{/if}
					{m.refresh()}
				</button>
			{/snippet}

			{#if exgposList.length}
				<div class="bb-kpis px-3 pt-3">
					<Kpi compact label={m.exchange_positions()} value={exgposList.length} />
					<Kpi compact label={m.notional()} value={fmtAmount(posNotional, 2, 2)} />
					<Kpi compact label={m.unrealized_pnl()} value={fmtAmount(posPnl, 4, 2)} trend={posPnl} />
					<Kpi compact label={m.top_symbol_share()} value={fmtPct(topShare, 1)} />
				</div>
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.pair()}</th>
							<th>{m.side()}</th>
							<th class="num">{m.amount()}</th>
							<th class="num">{m.entry_price()}</th>
							<th class="num">{m.mark_price()}</th>
							<th class="num">{m.liquidation_price()}</th>
							<th class="num">{m.notional()}</th>
							<th class="num">{m.leverage()}</th>
							<th class="num">{m.unrealized_pnl()}</th>
							<th title={$displayTimezone}>{m.margin_mode()} / {m.time()}</th>
							<th class="bb-sticky-end w-0"><span class="sr-only">{m.actions()}</span></th>
						</tr>
					</thead>
					<tbody>
						{#each exgposList as pos, i (i)}
							<tr class="cursor-pointer" onclick={() => showOrder(i)}>
								<td class="font-medium whitespace-nowrap">{pos.symbol}</td>
								<td><SideTag compact side={pos.side === 'long' ? 'long' : 'short'} /></td>
								<td class="num">{fmtAmount(pos.contracts)}</td>
								<td class="num">{fmtAmount(pos.entryPrice)}</td>
								<td class="num">{fmtAmount(pos.markPrice)}</td>
								<td
									class="num"
									class:text-warning={liqNear(pos)}
									title={liqNear(pos) ? m.liq_price_near() : undefined}
								>
									{fmtAmount(pos.liquidationPrice || null)}
								</td>
								<td class="num">{fmtAmount(pos.notional, 2, 2)}</td>
								<td class="num">{leverageText(pos.leverage) || '-'}</td>
								<td class="num {trend(pos.unrealizedPnl)}">{fmtAmount(pos.unrealizedPnl, 4, 2)}</td>
								<td class="whitespace-nowrap">
									{marginModeLabel(pos.marginMode)}
									<div class="text-xs bb-subtle">{fmtTime(pos.timestamp)}</div>
								</td>
								<td
									class="bb-sticky-end cursor-default text-right"
									onclick={(event) => event.stopPropagation()}
								>
									<div class="bb-actions2">
										<button type="button" class="btn btn-ghost btn-xs" onclick={() => showOrder(i)}>
											{m.details()}
										</button>
										{#if canTrade}
											<button
												type="button"
												class="btn btn-ghost btn-xs text-error"
												onclick={() => clickCloseExgPos(i)}
											>
												{m.close_position()}
											</button>
										{:else}
											<span aria-hidden="true"></span>
										{/if}
									</div>
									{#if !showCloseExg && positionCloseReceipt?.symbol === pos.symbol && positionCloseReceipt?.side === pos.side}
										<div class="min-w-48 text-left">
											<OperationReceiptView
												receipt={positionCloseReceipt?.result}
												action={m.close_position()}
											/>
										</div>
									{/if}
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			{:else if fetching}
				{@render skeletonRows()}
			{:else}
				<EmptyState
					icon="table"
					title={m.dashm_pos_empty_title()}
					description={m.dashm_pos_empty_desc()}
				/>
			{/if}
		</Panel>
	{/if}
</div>

<!-- 详情抽屉 -->
<InOutOrderDetail
	bind:show={showOdDetail}
	order={selectedOrder}
	editable={(selectedOrder?.status ?? 0) < 4}
	lifecycleExchange={detailExchange}
	{loadLifecycle}
	actions={selectedOrder &&
	((canTrade && selectedOrder.status < 4) || botCloseReceipt?.id === String(selectedOrder.id))
		? orderActions
		: undefined}
>
	{#snippet diagnostics(order)}
		<DiagnosticLinks
			current="order"
			name="{m.order()} #{order.id}"
			selection={linkedOrderDiagnostics(order, linked)}
		/>
	{/snippet}
</InOutOrderDetail>
{#if $acc.env !== 'dry_run'}
	<ExgOrderDetail bind:show={showExOdDetail} order={selectedExgOrder} />
	<ExgPositionDetail
		bind:show={showExgPosDetail}
		pos={selectedExgPos}
		actions={canTrade ? positionActions : undefined}
	/>
{/if}

<Modal
	title={entryReview ? m.live_review_entry() : m.open_order()}
	bind:show={showOpenOrder}
	width={560}
	buttons={[]}
>
	{#if entryReview && entryJob}
		<dl class="bb-dl">
			<dt>{m.live_account()}</dt>
			<dd>
				<span class="font-medium">{$acc.account}</span>
				{#if $acc.env}<EnvBadge env={$acc.env} compact />{/if}
			</dd>
			<dt>{m.strat_job()}</dt>
			<dd>{entryJob.pair} · {entryJob.tf} · {entryJob.strategy}</dd>
			<dt>{m.side()}</dt>
			<dd><SideTag side={entrySide === 'long' ? 'long' : 'short'} /></dd>
			<dt>{m.enter_cost()}</dt>
			<dd>{fmtAmount(entryCost ?? null)} {getQuoteCode(entryJob.pair) || '-'}</dd>
			<dt>{m.order_type()}</dt>
			<dd>{entryType === 'limit' ? `${m.limit_order()} · ${entryLimit}` : m.market_order()}</dd>
			{#if entryStopLoss}
				<dt>{m.stop_loss_price()}</dt>
				<dd>{entryStopLoss}</dd>
			{/if}
		</dl>
		<div class="mt-3">
			<OperationReceiptView
				receipt={entryReceipt?.result}
				action={m.open_order()}
				success={m.live_entry_submitted()}
			/>
		</div>
		<div class="mt-4 flex justify-end gap-2">
			<button
				class="btn btn-sm btn-ghost"
				disabled={openingOd}
				use:focusOnMount
				onclick={() => (entryReview = false)}>{m.edit()}</button
			>
			<button class="btn btn-sm btn-primary" disabled={openingOd} onclick={doOpenOrder}>
				{#if openingOd}<span class="loading loading-spinner loading-xs" aria-hidden="true"
					></span>{/if}
				{m.confirm()}
			</button>
		</div>
	{:else}
		<form
			class="grid gap-x-4 gap-y-3 sm:grid-cols-2"
			onsubmit={(event) => {
				event.preventDefault();
				if (entryJob && entryCost && (entryType !== 'limit' || entryLimit)) entryReview = true;
			}}
		>
			<label class="flex flex-col gap-1 text-sm sm:col-span-2">
				<span class="bb-muted">{m.strat_job()}</span>
				<select class="select select-sm w-full" bind:value={selectedJob} required>
					{#each entryJobs as job (jobKey(job))}
						<option value={jobKey(job)}>{job.pair} · {job.tf} · {job.strategy}</option>
					{/each}
				</select>
			</label>
			<label class="flex flex-col gap-1 text-sm">
				<span class="bb-muted">{m.side()}</span>
				<select class="select select-sm w-full" bind:value={entrySide}>
					<option value="long">{m.long()}</option>
					<option value="short">{m.short()}</option>
				</select>
			</label>
			<label class="flex flex-col gap-1 text-sm">
				<span class="bb-muted">{m.enter_cost()} {entryJob ? getQuoteCode(entryJob.pair) : ''}</span>
				<input
					class="input input-sm w-full"
					type="number"
					min="0.00000001"
					step="any"
					bind:value={entryCost}
					required
				/>
			</label>
			<label class="flex flex-col gap-1 text-sm">
				<span class="bb-muted">{m.order_type()}</span>
				<select class="select select-sm w-full" bind:value={entryType}>
					<option value="market">{m.market_order()}</option>
					<option value="limit">{m.limit_order()}</option>
				</select>
			</label>
			{#if entryType === 'limit'}
				<label class="flex flex-col gap-1 text-sm">
					<span class="bb-muted">{m.price()}</span>
					<input
						class="input input-sm w-full"
						type="number"
						min="0.00000001"
						step="any"
						bind:value={entryLimit}
						required
					/>
				</label>
			{/if}
			<label class="flex flex-col gap-1 text-sm">
				<span class="bb-muted">{m.stop_loss_price()}</span>
				<input
					class="input input-sm w-full"
					type="number"
					min="0.00000001"
					step="any"
					bind:value={entryStopLoss}
				/>
			</label>
			<div class="flex justify-end sm:col-span-2">
				<button type="submit" class="btn btn-sm btn-primary" disabled={openingOd}
					>{m.live_review_entry()}</button
				>
			</div>
		</form>
	{/if}
</Modal>

{#if $acc.env !== 'dry_run' && !showCloseReview}
	<Modal title={m.close_position()} bind:show={showCloseExg} width={480} buttons={[]}>
		<div class="flex flex-col gap-3">
			<dl class="bb-dl">
				<dt>{m.pair()}</dt>
				<dd>
					<span class="font-medium">{closeExgPos.symbol}</span> · {closeExgPos.side === 'short'
						? m.short()
						: m.long()}
				</dd>
				<dt>{m.hold_pos()}</dt>
				<dd>{closeExgPos.initAmount}</dd>
			</dl>

			<label class="flex flex-col gap-1 text-sm" for="close-amount">
				<span class="bb-muted">{m.close_amount()}</span>
				<input
					id="close-amount"
					type="number"
					class="input input-sm w-full"
					bind:value={closeExgPos.amount}
					step="0.00000001"
				/>
			</label>

			<label class="flex flex-col gap-1 text-sm" for="close-percent">
				<span class="bb-muted"
					>{m.close_ratio()} <span class="tabular-nums">{closeExgPos.percent}%</span></span
				>
				<input
					id="close-percent"
					type="range"
					min="0"
					max="100"
					class="range range-primary range-sm w-full"
					bind:value={closeExgPos.percent}
					oninput={() => onPosAmountChg(closeExgPos.percent)}
				/>
			</label>

			<fieldset class="flex flex-col gap-1 text-sm">
				<legend class="bb-muted mb-1">{m.order_type()}</legend>
				<div class="flex gap-5">
					<label class="flex cursor-pointer items-center gap-2">
						<input
							type="radio"
							class="radio radio-sm"
							bind:group={closeExgPos.orderType}
							value="market"
						/>
						<span>{m.market_order()}</span>
					</label>
					<label class="flex cursor-pointer items-center gap-2">
						<input
							type="radio"
							class="radio radio-sm"
							bind:group={closeExgPos.orderType}
							value="limit"
						/>
						<span>{m.limit_order()}</span>
					</label>
				</div>
			</fieldset>

			{#if closeExgPos.orderType === 'limit'}
				<label class="flex flex-col gap-1 text-sm" for="close-limit-price">
					<span class="bb-muted">{m.price()}</span>
					<input
						id="close-limit-price"
						type="number"
						class="input input-sm w-full"
						bind:value={closeExgPos.price}
						step="0.00000001"
					/>
				</label>
			{/if}

			{#if positionCloseReceipt?.symbol === closeExgPos.symbol && positionCloseReceipt?.side === closeExgPos.side}
				<OperationReceiptView receipt={positionCloseReceipt?.result} action={m.close_position()} />
			{/if}
			<div class="mt-1 flex justify-end gap-2">
				<button type="button" class="btn btn-sm btn-ghost" onclick={() => (showCloseExg = false)}
					>{m.cancel()}</button
				>
				<button
					type="button"
					class="btn btn-sm btn-outline btn-error bb-tap"
					disabled={!closeExgPos.symbol ||
						!(closeExgPos.amount > 0) ||
						(closeExgPos.orderType === 'limit' && !closeExgPos.price)}
					onclick={() =>
						previewClose({
							source: 'position',
							symbol: closeExgPos.symbol,
							side: closeExgPos.side,
							amount: closeExgPos.amount,
							orderType: closeExgPos.orderType,
							price: closeExgPos.price
						})}
				>
					{m.wp16_close_preview()}
				</button>
			</div>
		</div>
	</Modal>
{/if}

<Modal title={m.wp16_close_preview()} bind:show={showCloseReview} width={720} buttons={[]}>
	{#if closeReview && closeReview.account === $acc}
		{@const target = closeReview.target}
		<div class="flex flex-col gap-3">
			<dl class="bb-dl">
				<dt>{m.live_account()}</dt>
				<dd>
					<strong>{closeReview.account.account}</strong>
					{#if closeReview.account.env}<EnvBadge env={closeReview.account.env} compact />{/if}
				</dd>
				{#if (target.source === 'bot' && target.orderId === 'all') || (target.source === 'position' && target.symbol === 'all')}
					<dt>{m.dashm_close_scope()}</dt>
					<dd><strong class="text-error">{m.dashm_close_all()}</strong></dd>
				{/if}
				{#if target.source === 'position' && target.symbol !== 'all'}
					<dt>{m.order_type()}</dt>
					<dd>
						<strong
							>{target.orderType === 'limit'
								? `${m.limit_order()} · ${target.price}`
								: m.market_order()}</strong
						>
					</dd>
				{/if}
			</dl>
			{#if closeReview.error}
				<p class="text-error text-sm" role="alert">{closeReview.error}</p>
			{:else if !closeReview.items}
				<p class="flex items-center gap-2 text-sm bb-muted" role="status">
					<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
				</p>
			{:else if !closeReview.items.length}
				<p class="text-sm bb-muted" role="status">{m.wp16_no_close_items()}</p>
			{:else}
				<div class="max-h-80 overflow-auto rounded-md border border-base-300">
					<table class="table table-sm table-pin-rows">
						<thead>
							<tr>
								<th>{m.symbol()}</th>
								<th>{m.side()}</th>
								<th class="num">{m.amount()}</th>
								<th class="num">{m.notional()}</th>
								<th class="num">{m.wp16_estimated_pnl()}</th>
							</tr>
						</thead>
						<tbody>
							{#each closeReview.items as row, i (i)}
								<tr>
									<th
										scope="row"
										class="whitespace-nowrap font-medium normal-case text-base-content"
									>
										{row.symbol}
										{#if row.order_id}<span class="bb-subtle font-normal">#{row.order_id}</span
											>{/if}
									</th>
									<td><SideTag compact side={row.side === 'short' ? 'short' : 'long'} /></td>
									<td class="num">
										{fmtAmount(row.quantity)}
										{#if row.quantity_unit}<span class="bb-subtle"
												>{row.quantity_unit === 'contract'
													? m.ux24_unit_contract()
													: row.quantity_unit}</span
											>{/if}
									</td>
									<td class="num">
										{fmtAmount(row.notional, moneyDigits(row.currency), 2)}
										{#if row.currency}<span class="bb-subtle">{row.currency}</span>{/if}
									</td>
									<td class="num {trend(row.pnl)}">
										{fmtAmount(row.pnl, Math.max(4, moneyDigits(row.currency)), 2)}
										{#if row.currency}<span class="bb-subtle">{row.currency}</span>{/if}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
				<p class="text-xs bb-subtle">{m.wp16_close_preview_basis()}</p>
			{/if}
			<div class="flex justify-end gap-2">
				<button
					class="btn btn-sm btn-ghost"
					disabled={closeSubmitting}
					use:focusOnMount
					onclick={() => (showCloseReview = false)}>{m.cancel()}</button
				>
				<button
					class="btn btn-sm btn-error bb-tap"
					disabled={closeSubmitting || !canTrade || !closeReview.items?.length}
					onclick={submitClose}
				>
					{#if closeSubmitting}<span class="loading loading-spinner loading-xs" aria-hidden="true"
						></span>{/if}
					{closeSubmitting
						? m.loading()
						: m.dashm_close_confirm({ count: closeReview.items?.length ?? 0 })}
				</button>
			</div>
		</div>
	{/if}
</Modal>
