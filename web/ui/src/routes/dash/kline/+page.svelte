<script lang="ts">
	import SharedHistory from '$lib/dash/SharedHistory.svelte';
	import { leverageText } from '$lib/dash/account-snapshot';
	import { getContext, untrack } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { displayTimezone } from '$lib/stores/timezone';
	import { page } from '$app/state';
	import { browser } from '$app/env';
	import Chart from '$lib/kline/Chart.svelte';
	import { groupOrderFilter, orderStopMS } from '$lib/kline/groupFilter';
	import { getAccApi } from '$lib/netio';
	import { alerts } from '$lib/stores/alerts';
	import type { OverlayCreate } from 'klinecharts';
	import { fmtDuration, fmtDateStr, fmtTime, parseInputTime } from '$lib/dateutil';
	import * as m from '$lib/paraglide/messages';
	import { ChartCtx, ChartSave } from '$lib/kline/chart';
	import { persisted } from 'svelte-persisted-store';
	import { derived, writable } from 'svelte/store';
	import RangeSlider from '$lib/dev/RangeSlider.svelte';
	import type { InOutOrder, OdGroup } from '$lib/order/types';
	import type { TradeInfo } from '$lib/kline/types';
	import { pagination } from '$lib/Snippets.svelte';
	import { chartPalette, makePeriod } from '$lib/kline/coms';
	import { fmtAmount } from '$lib/common';
	import Icon from '$lib/Icon.svelte';
	import { EmptyState } from '$lib/ui';
	import type { SymbolView } from '$lib/dev/common';
	import { InOutOrderDetail } from '$lib/order';
	import { getFirstValid } from '$lib/common';
	import _ from 'lodash';
	import { acc } from '$lib/dash/store';
	import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import {
		diagnosticFailure,
		linkedOrderDiagnostics,
		readDiagnostics
	} from '$lib/dash/diagnostics';

	// 状态变量
	let search = $state({
		strategy: '',
		enterTag: '',
		exitTag: '',
		symbol: '',
		startTime: '',
		endTime: '',
		groupBy: ''
	});
	// 'auto' keeps the legacy rule: group by the first filter that is left empty
	type GroupMode = 'auto' | 'symbol' | 'strategy' | 'enterTag' | 'exitTag';
	let groupMode = $state<GroupMode>('auto');
	let timeError = $state('');
	const groupModes: { key: GroupMode; label: () => string }[] = [
		{ key: 'auto', label: m.kline_group_auto },
		{ key: 'symbol', label: m.kline_group_symbol },
		{ key: 'strategy', label: m.kline_group_strategy },
		{ key: 'enterTag', label: m.kline_group_enter_tag },
		{ key: 'exitTag', label: m.kline_group_exit_tag }
	];

	let job = $state({
		strategy: '',
		enterTag: '',
		exitTag: '',
		symbol: '',
		// 下面条件跟search无关
		startMS: 0,
		endMS: 0,
		cursor: '',
		page: 0,
		pageSize: 10
	});

	let total = $state(0);
	// Cursors of the order pages seen so far: jobCursors[n - 1] opens page n (the first is empty).
	let jobCursors = $state.raw<string[]>(['']);
	let tradeList = $state<InOutOrder[]>([]);
	let pairOrders = $state<InOutOrder[]>([]);
	let detailOrder = $state<InOutOrder | null>(null);
	let clickOrder = $state<InOutOrder | null>(null);
	let drawOrder = $state<InOutOrder | null>(null);
	let drawMultiple = $state(true);
	let gpStart = $state(0);
	let gpEnd = $state(0);
	let timeRange = $state({ start: 0, end: 300 });
	let odNums = $state<number[]>([]);
	let exsMap = $state<Record<string, SymbolView> | null>(null);
	let showOrderModal = $state(false);

	// 分组统计相关
	let groupStats = $state<OdGroup[]>([]);
	let groupStatus = $state<'loading' | 'ready' | ReturnType<typeof diagnosticFailure>>('loading');
	const linked = $derived(readDiagnostics(page.url.searchParams));
	let groupRequest = 0;

	// 界面状态：侧栏、订单面板的展开与当前分组
	let showSide = $state(true);
	let showOrders = $state(true);
	let activeGroup = $state('');
	const groupLabel = $derived(
		(
			{
				symbol: m.symbol,
				strategy: m.strategy,
				enterTag: m.enter_tag,
				exitTag: m.exit_tag
			} as Record<string, () => string>
		)[search.groupBy]?.() ?? m.kline_groups()
	);

	// 面板开合后图表区域尺寸变化，通知图表重新布局
	function relayout() {
		setTimeout(
			() =>
				kcCtx.update((c) => {
					c.fireResize += 1;
					return c;
				}),
			0
		);
	}

	const kcCtx = writable<ChartCtx>(new ChartCtx());
	let saveRaw = new ChartSave();
	saveRaw.key = 'chart';
	const kcSave = persisted(saveRaw.key, saveRaw);
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({
			symbol: $kcSave.symbol.ticker || undefined,
			timeframe: $kcSave.period.timeframe || undefined,
			start_ms: $kcCtx.timeStart || undefined,
			end_ms: $kcCtx.timeEnd || undefined
		});
		return () => setAgentContext?.({});
	});
	const TRADE_GROUP = 'ban_trades';
	const maxLoadBars = 1000;
	let kc: Chart;

	$effect(() => {
		const context = linked;
		if (!$acc.token) return;
		let active = true;
		untrack(() => {
			search.symbol = context.pair ?? '';
			search.strategy = context.strategy ?? '';
			search.startTime = context.start_ms ? String(context.start_ms) : '';
			search.endTime = context.end_ms ? String(context.end_ms) : '';
			groupStats = [];
			tradeList = [];
			activeGroup = '';
			clickOrder = drawOrder = null;
			void loadGroupStats();
			void getAccApi('/exs_map').then((rsp) => {
				if (active && rsp.code === 200) exsMap = rsp.symbols;
			});
		});
		return () => {
			active = false;
			groupRequest++;
		};
	});

	// focusChart writes kcCtx, so the effect must depend on this boolean and not on the whole store
	const chartReady = $derived($kcCtx.initDone > 0);
	$effect(() => {
		const { pair, tf, start_ms, end_ms } = linked;
		const exs = pair && exsMap && Object.hasOwn(exsMap, pair) ? exsMap[pair] : undefined;
		if (!chartReady || !pair) return;
		if (!exs) {
			if (exsMap) untrack(() => alerts.error(`${m.bt_symbol_not_found()}: ${pair}`));
			return;
		}
		untrack(() => {
			const period = tf && /^[1-9]\d{0,3}[smhdw]$/.test(tf) ? makePeriod(tf) : $kcSave.period;
			const end = end_ms ?? Date.now();
			const start = start_ms ?? end - period.secs * 1000 * 300;
			if (start >= end) return;
			focusChart(pair, exs, period, start, Math.min(end, start + period.secs * 1000 * 1000));
		});
	});

	function focusChart(
		pair: string,
		exs: SymbolView,
		period: ReturnType<typeof makePeriod>,
		start: number,
		end: number
	) {
		kcSave.update((c) => {
			c.symbol = {
				sid: exs.sid,
				market: exs.market,
				exchange: exs.venue,
				ticker: pair,
				name: pair,
				shortName: pair
			};
			c.period = period;
			c.dateStart = fmtDateStr(start, 'YYYYMMDD', $displayTimezone);
			c.dateEnd = fmtDateStr(end + 86_400_000, 'YYYYMMDD', $displayTimezone);
			return c;
		});
		kcCtx.update((c) => {
			c.timeStart = start;
			c.timeEnd = end;
			c.fireOhlcv += 1;
			return c;
		});
	}

	let ordersShared = $state(false);
	let groupShared = $state(false);
	let ordersRequest = 0;
	let drawRequest = 0;
	async function loadOrders() {
		const request = ++ordersRequest;
		const rsp = await getAccApi('/orders', {
			symbol: job.symbol,
			strategy: job.strategy,
			enter_tag: job.enterTag,
			exit_tag: job.exitTag,
			start_ms: job.startMS || undefined,
			stop_ms: job.endMS || undefined,
			limit: job.pageSize,
			cursor: job.cursor || undefined
		});
		if (request !== ordersRequest) return;
		if (rsp.code === 200) {
			tradeList = rsp.items ?? [];
			ordersShared = tradeList.some(
				(od) => (od as { history_shared_across_accounts?: boolean }).history_shared_across_accounts
			);
			jobCursors = [
				...jobCursors.slice(0, Math.max(job.page, 1)),
				...(rsp.next_cursor ? [rsp.next_cursor as string] : [])
			];
		} else {
			alerts.error(rsp.msg ?? m.load_orders_failed());
			return;
		}
		if (tradeList.length > 0 && !clickOrder) {
			onOrderSelect(tradeList[0]);
		}
	}

	async function loadGroupStats() {
		if (groupMode !== 'auto') {
			search.groupBy = groupMode;
		} else if (!search.symbol) {
			search.groupBy = 'symbol';
		} else if (!search.strategy) {
			search.groupBy = 'strategy';
		} else if (!search.enterTag) {
			search.groupBy = 'enterTag';
		} else if (!search.exitTag) {
			search.groupBy = 'exitTag';
		}
		const start = parseInputTime(search.startTime);
		const end = parseInputTime(search.endTime);
		if (Number.isNaN(start) || Number.isNaN(end)) {
			timeError = m.invalid_input_time();
			return;
		}
		if (start && end && start >= end) {
			timeError = m.kline_end_before_start();
			return;
		}
		timeError = '';
		// The API's optional string fields accept decimal Unix milliseconds.
		groupStatus = 'loading';
		const version = ++groupRequest;
		const rsp = await getAccApi('/group_sta', {
			group_by:
				{ enterTag: 'enter_tag', exitTag: 'exit_tag' }[search.groupBy] ??
				(search.groupBy || undefined),
			symbol: search.symbol || undefined,
			strategy: search.strategy || undefined,
			enter_tag: search.enterTag || undefined,
			exit_tag: search.exitTag || undefined,
			start_time: search.startTime.trim() ? String(start) : undefined,
			end_time: search.endTime.trim() ? String(end) : undefined
		});
		if (version !== groupRequest) return;
		groupStatus = rsp.code === 200 ? 'ready' : diagnosticFailure(rsp.code, rsp.msg);

		if (rsp.code === 200) {
			groupStats = rsp.items ?? [];
			groupShared = !!rsp.history_shared_across_accounts;
		}
	}

	function clickOdGroup(stat: OdGroup) {
		activeGroup = stat.key;
		if (!showOrders) {
			showOrders = true;
			relayout();
		}
		odNums = stat.nums;
		gpStart = stat.minTime;
		gpEnd = stat.maxTime;
		Object.assign(job, groupOrderFilter(search, search.groupBy, stat.key));
		// follow the group's first order on the chart
		clickOrder = null;
		job.startMS = stat.minTime;
		job.endMS = orderStopMS(stat.maxTime);
		job.cursor = '';
		jobCursors = [''];
		job.page = 1;
		loadOrders();
	}

	function changeTimeRange(start: number, end: number) {
		let rangeMS = gpEnd - gpStart;
		job.startMS = Math.round(gpStart + (start / 1000) * rangeMS);
		job.endMS = orderStopMS(Math.round(gpStart + (end / 1000) * rangeMS));
		job.cursor = '';
		jobCursors = [''];
		job.page = 1;
		loadOrders();
	}

	function handlePageChange(newPage: number) {
		if (newPage == job.page) return;
		const cursor = jobCursors[newPage - 1];
		if (cursor === undefined) return;
		job.cursor = cursor;
		job.page = newPage;
		loadOrders();
	}

	function handlePageSizeChange(newSize: number) {
		job.pageSize = newSize;
		job.cursor = '';
		jobCursors = [''];
		job.page = 1;
		loadOrders();
	}

	function onOrderSelect(order: InOutOrder) {
		const request = ++drawRequest;
		clickOrder = order;
		drawOrder = order;
		const exs = exsMap?.[order.symbol];
		if (!exs) {
			alerts.error(`symbol ${order.symbol} not found in ${Object.keys(exsMap || {}).length} items`);
			return;
		}
		const period = makePeriod(order.timeframe);
		const tfMSecs = period.secs * 1000;
		const showStartMS = order.enter_at - tfMSecs * 300;
		// 未平仓订单没有出场时间：显示到当前最新的 K 线；持仓很久时入场点让位于最新行情
		const showEndMS = order.exit_at > 0 ? order.exit_at + tfMSecs * 100 : Date.now();
		const loadStartMS = Math.max(showStartMS, showEndMS - tfMSecs * maxLoadBars);

		function fireLoad() {
			if (!exs) return;
			focusChart(order.symbol, exs, period, loadStartMS, showEndMS);
		}

		pairOrders = [drawOrder];
		if (!drawMultiple) {
			fireLoad();
			return;
		}
		getAccApi('/orders', {
			symbol: order.symbol,
			strategy: job.strategy,
			enter_tag: job.enterTag,
			exit_tag: job.exitTag,
			start_ms: showStartMS,
			stop_ms: showEndMS,
			limit: 100
		}).then((rsp) => {
			if (request !== drawRequest) return;
			if (rsp.code === 200) {
				pairOrders = rsp.items ?? [];
				fireLoad();
			} else {
				alerts.error(rsp.msg || 'load orders failed');
			}
		});
	}

	let paintOrders = _.debounce(() => {
		if (!drawOrder || !kc) return;
		if (pairOrders.length === 0) {
			console.log('no match orders to show');
			return;
		}
		const chartObj = kc.getChart();
		if (!chartObj) return;

		chartObj.removeOverlay({ groupId: TRADE_GROUP });
		const klineDatas = chartObj.getDataList();
		if (klineDatas.length == 0) return;

		// 计算缩放比例
		const tfMSecs = $kcSave.period.secs * 1000;
		const range = chartObj.getVisibleRange();
		const lastBarMS = klineDatas[klineDatas.length - 1].timestamp;
		const showEndMS =
			drawOrder.exit_at > 0 ? drawOrder.exit_at + tfMSecs * 20 : lastBarMS + tfMSecs;
		const showStartMS = Math.max(drawOrder.enter_at - tfMSecs * 20, showEndMS - tfMSecs * 400);
		const showBarNum = Math.ceil((showEndMS - showStartMS) / tfMSecs);
		const scale = (range.to - range.from) / showBarNum;

		chartObj.scrollToTimestamp(showEndMS, 0);
		setTimeout(() => {
			chartObj.zoomAtTimestamp(scale, showEndMS, 0);
		}, 10);

		// 绘制订单标记，线条颜色取自主题令牌（提示框用面板样式）：多单入场主色、空单入场警告色，出场用信息色与中性色
		const palette = chartPalette();
		pairOrders.forEach((td) => {
			const color = td.short ? palette.warning : palette.primary;
			const exitColor = td.short ? palette.neutral : palette.info;
			const inAction = `${td.short ? m.open_short() : m.open_long()}`;
			const outAction = `${td.short ? m.close_short() : m.close_long()}`;
			const isActive = td.id === drawOrder?.id;
			const enterMS = getFirstValid([td.enter?.update_at, td.enter?.create_at, td.enter_at]);

			const inText = `${inAction} ${td.enter_tag} ${leverageText(td.leverage)}
${td.strategy}
${m.order()}: ${td.enter?.order_id}
${m.entry()}: ${fmtTime(enterMS, $displayTimezone)}
${m.price()}: ${fmtAmount(td.enter?.average)}
${m.amount()}: ${fmtAmount(td.enter?.amount)}
${m.cost()}: ${fmtAmount(td.quote_cost, 2, 2)}`;

			const points = [
				{
					timestamp: enterMS,
					value: getFirstValid([td.enter?.average, td.enter?.price, td.init_price])
				}
			];

			if (td.exit && (td.exit?.create_at || td.exit_at)) {
				const exitMS = getFirstValid([td.exit?.update_at, td.exit?.create_at, td.exit_at]);
				const outText = `${outAction} ${td.exit_tag} ${leverageText(td.leverage)}
${td.strategy}
${m.order()}: ${td.exit?.order_id}
${m.exit()}: ${fmtTime(exitMS, $displayTimezone)}
${m.price()}: ${fmtAmount(td.exit?.average)}
${m.amount()}: ${fmtAmount(td.exit?.amount)}
${m.profit()}: ${(td.profit_rate * 100).toFixed(1)}% ${fmtAmount(td.profit, 2, 2)}
${m.holding()}: ${fmtDuration(Math.max(0, exitMS - enterMS) / 1000)}`;

				points.push({
					timestamp: exitMS,
					value: getFirstValid([td.exit?.average, td.exit?.price, td.init_price])
				});

				chartObj.createOverlay({
					name: 'trade',
					groupId: TRADE_GROUP,
					points,
					extendData: {
						line_color: color,
						in_color: color,
						in_text: inText,
						out_color: exitColor,
						out_text: outText,
						out_pnl_line: 6,
						out_pnl: td.profit,
						active: isActive
					} as TradeInfo
				} as OverlayCreate);
				return;
			}
			if (!isActive) return;

			chartObj.createOverlay({
				name: 'note',
				groupId: TRADE_GROUP,
				points,
				extendData: {
					line_color: color,
					in_color: color,
					in_text: inText,
					active: td.id === drawOrder?.id
				} as TradeInfo
			} as OverlayCreate);
		});
	}, 200);

	const klineLoad = derived(kcCtx, ($ctx) => $ctx.klineLoaded);
	klineLoad.subscribe(() => {
		paintOrders();
	});

	function onOrderDetail(order: InOutOrder) {
		detailOrder = order;
		showOrderModal = true;
	}

	function formatPercent(num: number) {
		return (num * 100).toFixed(1) + '%';
	}

	// 与订单卡片一致的盈亏率口径：盈亏 / 入场成交额
	function orderProfitRate(order: InOutOrder) {
		const rate = order.profit / ((order.enter?.filled || 0) * (order.enter?.average || 1));
		return Number.isFinite(rate) && rate ? formatPercent(rate) : '0%';
	}

	function activate(event: KeyboardEvent, action: () => void) {
		if (event.target !== event.currentTarget || (event.key !== 'Enter' && event.key !== ' '))
			return;
		event.preventDefault();
		action();
	}
</script>

<!-- 全屏工作区：左侧可折叠的筛选与分组，中间图表，底部可折叠的订单面板 -->
<div class="kl-live">
	<h1 class="sr-only">{m.kline()}</h1>
	{#if showSide}
		<aside class="kl-side" aria-label={m.kline_filter_panel()}>
			<header class="kl-head">
				<h2 class="min-w-0 flex-1 truncate text-sm font-semibold">{m.kline_filter_panel()}</h2>
				<button
					type="button"
					class="btn btn-ghost btn-sm btn-square"
					title={m.kline_collapse()}
					aria-label={m.kline_collapse()}
					aria-expanded="true"
					onclick={() => {
						showSide = false;
						relayout();
					}}
				>
					<Icon name="double-left" class="size-4" />
				</button>
			</header>
			<div class="px-3 empty:hidden"><SharedHistory show={ordersShared || groupShared} /></div>
			<form
				class="grid grid-cols-2 gap-x-2 gap-y-2 border-b border-base-300 p-3"
				onsubmit={(e) => {
					e.preventDefault();
					void loadGroupStats();
				}}
			>
				<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
					<span class="bb-muted">{m.symbol()}</span>
					<input type="text" class="input input-sm w-full" bind:value={search.symbol} />
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-xs">
					<span class="bb-muted">{m.strategy()}</span>
					<input type="text" class="input input-sm w-full" bind:value={search.strategy} />
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-xs">
					<span class="bb-muted">{m.enter_tag()}</span>
					<input type="text" class="input input-sm w-full" bind:value={search.enterTag} />
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-xs">
					<span class="bb-muted">{m.exit_tag()}</span>
					<input type="text" class="input input-sm w-full" bind:value={search.exitTag} />
				</label>
				<label class="col-span-2 flex min-w-0 flex-col gap-1 text-xs">
					<span class="bb-muted">{m.start_time()} ({$displayTimezone})</span>
					<input
						type="text"
						class="input input-sm w-full"
						placeholder="YYYYMMDD"
						inputmode="numeric"
						autocomplete="off"
						aria-invalid={timeError ? 'true' : undefined}
						aria-describedby={timeError ? 'kl-time-err' : undefined}
						bind:value={search.startTime}
					/>
				</label>
				<label class="col-span-2 flex min-w-0 flex-col gap-1 text-xs">
					<span class="bb-muted">{m.end_time()} ({$displayTimezone})</span>
					<input
						type="text"
						class="input input-sm w-full"
						placeholder="YYYYMMDD"
						inputmode="numeric"
						autocomplete="off"
						aria-invalid={timeError ? 'true' : undefined}
						aria-describedby={timeError ? 'kl-time-err' : undefined}
						bind:value={search.endTime}
					/>
				</label>
				{#if timeError}
					<p id="kl-time-err" class="col-span-2 text-xs text-error" role="alert">{timeError}</p>
				{/if}
				<button type="submit" class="btn btn-sm col-span-2 mt-1">
					<Icon name="search" class="size-4" />{m.search()}
				</button>
			</form>

			<!-- 分组统计 -->
			<div class="flex flex-wrap items-center gap-2 border-b border-base-300 px-3 py-1.5">
				<span class="text-[0.8125rem] bb-muted">{m.kline_group_by()}</span>
				<div class="join" role="group" aria-label={m.kline_group_by()}>
					{#each groupModes as option (option.key)}
						<button
							type="button"
							class="btn btn-xs join-item {groupMode === option.key ? 'is-on' : ''}"
							aria-pressed={groupMode === option.key}
							onclick={() => {
								if (groupMode === option.key) return;
								groupMode = option.key;
								activeGroup = '';
								void loadGroupStats();
							}}>{option.label()}</button
						>
					{/each}
				</div>
			</div>
			<div class="min-h-0 flex-1 overflow-auto">
				{#if groupStatus === 'loading'}
					<div class="flex flex-col gap-2 p-3" role="status" aria-label={m.loading()}>
						<span class="skeleton h-4 w-3/4"></span>
						<span class="skeleton h-4 w-full"></span>
						<span class="skeleton h-4 w-2/3"></span>
					</div>
				{:else if groupStatus !== 'ready'}
					<div class="p-3"><DiagnosticError state={groupStatus} /></div>
				{:else if !groupStats.length}
					<p class="p-3 text-[0.8125rem] bb-muted">{m.kline_groups_empty()}</p>
				{:else}
					<table class="table table-xs table-pin-rows kl-groups">
						<thead>
							<tr>
								<th title={m.kline_group_hint()}>{groupLabel}</th>
								<th class="num">{m.orders()}</th>
								<th class="num">{m.win_rate()}</th>
								<th class="num">{m.tot_profit()}</th>
							</tr>
						</thead>
						<tbody>
							{#each groupStats as stat (stat.key)}
								<tr
									class="cursor-pointer"
									class:is-selected={activeGroup === stat.key}
									tabindex="0"
									aria-selected={activeGroup === stat.key}
									onclick={() => clickOdGroup(stat)}
									onkeydown={(e) => activate(e, () => clickOdGroup(stat))}
								>
									<td class="kl-group-key truncate" title={stat.key}>{stat.key}</td>
									<td class="num">{stat.closeNum}</td>
									<td class="num"
										>{stat.closeNum ? formatPercent(stat.winNum / stat.closeNum) : '-'}</td
									>
									<td class="num" class:up={stat.profitSum > 0} class:down={stat.profitSum < 0}
										>{fmtAmount(stat.profitSum, 2, 2)}</td
									>
								</tr>
							{/each}
						</tbody>
					</table>
				{/if}
			</div>
		</aside>
	{:else}
		<button
			type="button"
			class="kl-rail"
			title={m.kline_filter_panel()}
			aria-label={m.kline_filter_panel()}
			aria-expanded="false"
			onclick={() => {
				showSide = true;
				relayout();
			}}
		>
			<Icon name="filter" class="size-[1.125rem]" />
			<span class="kl-rail-text">{m.kline_filter_panel()}</span>
		</button>
	{/if}

	<div class="kl-main">
		<!-- K线图区域 -->
		<div class="kl-chart">
			<Chart bind:this={kc} ctx={kcCtx} save={kcSave} autoLoad={browser && !linked.pair} />
		</div>

		<!-- 订单面板 -->
		<section class="kl-orders" aria-label={m.kline_orders_panel()}>
			<header class="kl-head">
				<button
					type="button"
					class="btn btn-ghost btn-sm gap-1.5 px-2"
					aria-expanded={showOrders}
					title={showOrders ? m.kline_collapse() : m.kline_expand()}
					onclick={() => {
						showOrders = !showOrders;
						relayout();
					}}
				>
					<Icon
						name={showOrders ? 'chevron-down' : 'chevron-right'}
						class="size-3.5"
						lineWidth="2"
					/>
					<span class="font-semibold">{m.kline_orders_panel()}</span>
					{#if total > 0}<span class="num font-normal bb-subtle">{total}</span>{/if}
				</button>
				<details class="dropdown dropdown-top">
					<summary class="btn btn-ghost btn-sm gap-1 px-2">
						{m.nav_diagnose()}<Icon name="chevron-down" class="size-3.5" />
					</summary>
					<div
						class="dropdown-content z-30 mb-1 w-max max-w-[min(32rem,90vw)] rounded-md border border-base-300 bg-base-100 p-2 shadow-sm"
					>
						<DiagnosticLinks
							current="kline"
							selection={clickOrder
								? linkedOrderDiagnostics(clickOrder, linked)
								: {
										pair: search.symbol || undefined,
										strategy: search.strategy || undefined,
										start_ms: parseInputTime(search.startTime) || undefined,
										end_ms: parseInputTime(search.endTime) || undefined
									}}
						/>
					</div>
				</details>
				<div class="min-w-0 flex-1"></div>
				<label
					class="flex shrink-0 cursor-pointer items-center gap-2 text-xs bb-muted"
					title={m.kline_draw_multi_hint()}
				>
					<input
						type="checkbox"
						class="toggle toggle-xs"
						bind:checked={drawMultiple}
						onchange={() => clickOrder && onOrderSelect(clickOrder)}
					/>
					{m.draw_multi_orders()}
				</label>
			</header>
			{#if showOrders}
				<div class="kl-orders-body">
					{#if odNums.length}
						<div class="border-b border-base-300 px-3 py-1.5">
							<RangeSlider
								data={odNums}
								bind:start={timeRange.start}
								bind:end={timeRange.end}
								change={changeTimeRange}
							/>
						</div>
					{/if}
					{#if tradeList.length}
						<div class="min-h-0 flex-1 overflow-auto">
							<table class="table table-sm table-pin-rows">
								<thead>
									<tr>
										<th>{m.symbol()}</th>
										<th>{m.direction()}</th>
										<th>{m.enter_tag()}</th>
										<th class="num">{m.enter_price()}</th>
										<th>{m.exit_tag()}</th>
										<th class="num">{m.profit_rate()}</th>
										<th class="num max-xl:hidden">{m.profit()}</th>
										<th>{m.enter_time()}</th>
										<th class="max-xl:hidden">{m.exit_time()}</th>
										<th>{m.strategy()}</th>
										<th class="kl-act"><span class="sr-only">{m.details()}</span></th>
									</tr>
								</thead>
								<tbody>
									{#each tradeList as order (order.id)}
										<tr
											class="cursor-pointer"
											class:is-selected={clickOrder?.id === order.id}
											tabindex="0"
											aria-selected={clickOrder?.id === order.id}
											onclick={() => onOrderSelect(order)}
											onkeydown={(e) => activate(e, () => onOrderSelect(order))}
										>
											<td class="whitespace-nowrap font-medium">{order.symbol}</td>
											<td class="whitespace-nowrap"
												>{order.short ? m.short() : m.long()} {leverageText(order.leverage)}</td
											>
											<td class="max-w-28 truncate" title={order.enter_tag}>{order.enter_tag}</td>
											<td class="num"
												>{fmtAmount(order.enter?.average || order.enter?.price || 0)}</td
											>
											<td class="max-w-28 truncate" title={order.exit_tag}>{order.exit_tag}</td>
											<td class="num" class:up={order.profit > 0} class:down={order.profit < 0}
												>{orderProfitRate(order)}</td
											>
											<td
												class="num max-xl:hidden"
												class:up={order.profit > 0}
												class:down={order.profit < 0}>{fmtAmount(order.profit, 2, 2)}</td
											>
											<td class="whitespace-nowrap tabular-nums"
												>{fmtTime(order.enter_at, $displayTimezone)}</td
											>
											<td class="whitespace-nowrap tabular-nums max-xl:hidden"
												>{order.exit_at > 0 ? fmtTime(order.exit_at, $displayTimezone) : '-'}</td
											>
											<td class="max-w-36 truncate" title={order.strategy}>{order.strategy}</td>
											<td class="kl-act text-right">
												<button
													type="button"
													class="btn btn-ghost btn-xs"
													onclick={(e) => {
														e.stopPropagation();
														onOrderDetail(order);
													}}>{m.details()}</button
												>
											</td>
										</tr>
									{/each}
								</tbody>
							</table>
						</div>
					{:else}
						<div class="min-h-0 flex-1 overflow-auto">
							<EmptyState
								title={m.kline_orders_empty()}
								description={m.kline_orders_empty_desc()}
							/>
						</div>
					{/if}
					{#if tradeList.length || job.page > 0}
						<div class="border-t border-base-300 px-3 py-1.5">
							{@render pagination(
								total,
								job.pageSize,
								job.page,
								handlePageChange,
								handlePageSizeChange,
								jobCursors[job.page] === undefined
							)}
						</div>
					{/if}
				</div>
			{/if}
		</section>
	</div>

	<!-- 订单详情弹窗 -->
	<InOutOrderDetail bind:show={showOrderModal} order={detailOrder} editable={false}>
		{#snippet diagnostics(order)}
			<DiagnosticLinks
				current="kline"
				name="{m.order()} #{order.id}"
				selection={linkedOrderDiagnostics(order, linked)}
			/>
		{/snippet}
	</InOutOrderDetail>
</div>

<style>
	.kl-live {
		display: flex;
		flex-direction: column;
		min-width: 0;
		background: var(--color-base-100);
	}
	.kl-main {
		display: flex;
		flex-direction: column;
		flex: 1;
		min-width: 0;
		min-height: 0;
	}
	.kl-chart {
		display: flex;
		flex-direction: column;
		flex: 1 1 auto;
		height: 62dvh;
		min-height: 18rem;
	}
	.kl-head {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0 0.75rem;
		flex: none;
		min-height: 2.5rem;
		padding-inline: 0.25rem 0.75rem;
		border-bottom: 1px solid var(--color-base-300);
	}
	.kl-side .kl-head {
		padding-inline: 0.75rem 0.25rem;
	}
	.kl-orders {
		display: flex;
		flex-direction: column;
		flex: none;
		min-height: 0;
		border-top: 1px solid var(--color-base-300);
	}
	.kl-orders > .kl-head:last-child {
		border-bottom: 0;
	}
	.kl-orders-body {
		display: flex;
		flex-direction: column;
		height: clamp(11rem, 34dvh, 22rem);
	}
	.kl-side {
		display: flex;
		flex-direction: column;
		order: 2;
		min-height: 0;
		border-top: 1px solid var(--color-base-300);
	}
	.kl-rail {
		display: flex;
		align-items: center;
		gap: 0.5rem;
		order: 2;
		min-height: 2.5rem;
		padding-inline: 0.75rem;
		border-top: 1px solid var(--color-base-300);
		color: var(--bb-muted);
		font-size: 0.8125rem;
		cursor: pointer;
		transition:
			background-color 150ms var(--bb-ease),
			color 150ms var(--bb-ease);
	}
	.kl-rail:hover {
		background: var(--bb-hover);
		color: var(--color-base-content);
	}
	tr.is-selected > td {
		background: var(--bb-selected);
	}
	/* 分组表固定在窄侧栏内：名称列吃掉剩余宽度并截断，数值列始终完整可见 */
	.kl-groups {
		table-layout: fixed;
		width: 100%;
	}
	.kl-groups th:nth-child(2) {
		width: 3.25rem;
	}
	.kl-groups th:nth-child(3) {
		width: 4.25rem;
	}
	.kl-groups th:nth-child(4) {
		width: 5.5rem;
	}
	.kl-groups :is(th, td) {
		padding-inline: 0.375rem;
	}
	.kl-groups :is(th, td):first-child {
		padding-left: 0.75rem;
	}
	.kl-groups :is(th, td):last-child {
		padding-right: 0.75rem;
	}
	/* 操作列吸附在右缘，表格横向滚动时仍够得到 */
	.kl-act {
		position: sticky;
		right: 0;
		width: 1%;
		background: var(--color-base-100);
		box-shadow: -1px 0 0 var(--color-base-300);
	}
	tr.is-selected > td.kl-act {
		background: var(--bb-selected);
	}

	/* 桌面：占满顶栏以下的视口，侧栏在左 */
	@media (min-width: 1024px) {
		.kl-live {
			flex-direction: row;
			height: calc(100dvh - var(--bb-topbar-h));
		}
		.kl-chart {
			height: auto;
			min-height: 0;
		}
		.kl-side {
			order: 0;
			flex: none;
			width: 21rem;
			border-top: 0;
			border-right: 1px solid var(--color-base-300);
		}
		.kl-rail {
			order: 0;
			flex: none;
			flex-direction: column;
			width: 2.5rem;
			padding: 0.625rem 0 0;
			border-top: 0;
			border-right: 1px solid var(--color-base-300);
		}
		.kl-rail-text {
			display: none;
		}
	}
</style>
