<script lang="ts">
	import { page } from '$app/state';
	import { onMount, setContext, untrack } from 'svelte';
	import * as kc from 'klinecharts';
	import { type Nullable } from 'klinecharts';
	import { persisted } from 'svelte-persisted-store';
	import { ChartCtx, ChartSave } from './chart';
	import overlays from './overlays';
	import figures from './figures';
	import indicators from './indicators';
	import MyDatafeed from './mydatafeed';
	import {
		adjustFromTo,
		fmtDateStr,
		getUTCStamp,
		makeFormatDate,
		TFToSecs,
		parseInputTime
	} from '../dateutil';
	import type { BarArr, Period, SymbolInfo } from './types';
	import { barToKLine } from './bar';
	import DrawBar from './DrawBar.svelte';
	import { getApi } from '../netio';
	import { makeCloudInds } from './indicators/cloudInds';
	import { browser } from '$app/env';
	import {
		build_ohlcvs,
		chartPalette,
		GetNumberDotOffset,
		getThemeStyles,
		makePeriod
	} from './coms';
	import { alerts } from '../stores/alerts';
	import type { Writable } from 'svelte/store';
	import { derived, writable } from 'svelte/store';
	import MenuBar from './MenuBar.svelte';
	import ChartSummary from './ChartSummary.svelte';
	import _ from 'lodash';
	import { get } from 'svelte/store';
	import { registerUIHandler, UI_OPS, type UIOutcome } from '../agent/uibus';
	import {
		AGENT_GROUP,
		AGENT_SERIES_INDICATOR,
		TIMEFRAME_PATTERN,
		buildHighlight,
		buildMarkers,
		buildOverlays,
		buildSeries,
		clampRange,
		findSymbol,
		finite
	} from './agentui';
	import { resolveRange, settledDate } from './autoload';

	import { displayTimezone } from '$lib/stores/timezone';
	import * as m from '$lib/paraglide/messages';

	const datafeed = new MyDatafeed();
	overlays.forEach((o) => kc.registerOverlay(o));
	figures.forEach((f) => kc.registerFigure(f));
	// 助手/脚本结果里的折线序列：数值按时间戳放在 extendData 中，与回测序列叠加同一思路
	kc.registerIndicator<{ value?: number }, unknown, Record<number, number>>({
		name: AGENT_SERIES_INDICATOR,
		precision: 6,
		figures: [{ key: 'value', type: 'line' }],
		calc: (bars, ind) => bars.map(({ timestamp }) => ({ value: ind.extendData?.[timestamp] }))
	});
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	indicators.forEach((o: any) => {
		if (o.extendData == 'datafeed') {
			o.extendData = datafeed;
		}
		kc.registerIndicator(o);
	});

	let {
		ctx: ctxProp = writable<ChartCtx>(new ChartCtx()),
		save: saveProp = persisted('chart', new ChartSave()),
		class: className = '',
		autoLoad = false,
		deepLink = undefined,
		homeLink = false
	}: {
		ctx: Writable<ChartCtx>;
		save: Writable<ChartSave>;
		class?: string;
		/** load the saved instrument as soon as the chart is ready */
		autoLoad?: boolean;
		/** instrument, period and range named by the page address; applied before the first load */
		deepLink?: { pair?: string; tf?: string; start_ms?: number; end_ms?: number };
		/** 独立 /kline 页没有外壳，工具条最左侧显示回研究端首页的 Logo 链接 */
		homeLink?: boolean;
	} = $props();
	// the stores are fixed for the life of the chart: its context, subscriptions and children capture them once
	const ctx = untrack(() => ctxProp);
	const save = untrack(() => saveProp);

	const maxBarNum = 5000;
	if ($save.key) {
		$save.key = 'chart';
	}
	// state saved before empty dates meant "latest" holds the dates of the first visit
	if (!$save.rangeVersion) {
		save.update((c) => ({ ...c, dateStart: '', dateEnd: '', rangeVersion: 2 }) as ChartSave);
	}

	let chartRef: HTMLElement;
	const summaryId = $props.id();
	// what the bars on the canvas belong to, for the chart's text alternative
	let shown = $state.raw<{ symbol: string; period: string }>();
	let showTable = $state(false);
	let drawBarRef = $state<DrawBar>();
	const chart: Writable<Nullable<kc.Chart>> = writable(null);
	const batchNum = 500;
	const autoLoadDelay = 250;
	const typingDelay = 700;

	setContext('ctx', ctx);
	setContext('save', save);
	setContext('chart', chart);
	setContext('alerts', alerts);
	setContext('datafeed', datafeed);

	async function loadCloudInds() {
		const rsp = await getApi('/kline/all_inds');
		if (rsp.code != 200) {
			console.error('load cloud inds net error', rsp);
		} else {
			const oldIndMap = $ctx.allInds.reduce(
				(data, v) => {
					data[v.name] = true;
					return data;
				},
				{} as Record<string, boolean>
			);
			// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
			const ind_arr = rsp.data as any[];
			ind_arr
				// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
				.map((v: any) => {
					return { cloud: true, ...v };
				})
				// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
				.forEach((v: any) => {
					if (!oldIndMap[v.name]) {
						$ctx.allInds.push(v);
					}
				});
			// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
			makeCloudInds(ind_arr).forEach((o: any) => {
				kc.registerIndicator(o);
			});
			$ctx.cloudIndLoaded += 1;
		}
	}
	if (browser) {
		loadCloudInds();
	}

	onMount(() => {
		const element = chartRef;
		chart.set(
			kc.init(element, {
				timezone: $displayTimezone,
				customApi: {
					formatDate: makeFormatDate($save.period.timespan, $displayTimezone)
				}
			})
		);
		// klinecharts 用 tabindex="1"，会把图表排到整页 Tab 序列最前
		for (const node of element.querySelectorAll<HTMLElement>('[tabindex]')) node.tabIndex = 0;
		const resize = () => {
			$chart?.resize();
		};
		window.addEventListener('resize', resize);
		// 侧栏、助手面板、画线栏开合都会改变图表区域尺寸，不只是窗口缩放
		const sizeWatch = new ResizeObserver(resize);
		sizeWatch.observe(element);
		let chartObj = $chart!;
		chartObj.setLoadMoreDataCallback(({ type, data, callback }) => {
			// between a new selection and its load, older bars still belong to the previous one
			if ($ctx.loadingKLine || loadKey() !== shownKey) {
				callback([], true);
				return;
			}
			const request = historyRequest;
			$ctx.loadingKLine = true;
			// newer bars come from the live subscription
			if (type !== 'forward') {
				$ctx.loadingKLine = false;
				callback([], false);
				return;
			}
			let from = 0,
				to = 0;
			if (data) {
				to = data.timestamp;
				from = adjustFromTo($save.period, to, batchNum)[0];
			}
			const strategy = page.url.searchParams.get('strategy');
			datafeed
				.getHistoryKLineData({
					symbol: $save.symbol,
					period: $save.period,
					from,
					to,
					strategy
				})
				.then((res) => {
					if (request !== historyRequest) return;
					callback(res.data, res.data.length >= batchNum);
					$ctx.klineLoaded += 1;
					if (res.lays && res.lays.length > 0) {
						res.lays.forEach((o) => {
							drawBarRef?.addOverlay(o);
						});
					}
				})
				.finally(() => {
					if (request === historyRequest) $ctx.loadingKLine = false;
				});
		});
		applyTheme();
		chartObj.subscribeAction(kc.ActionType.OnVisibleRangeChange, avoidLegend);
		// 图表配色跟随界面主题：html 的 data-theme 变化时重新读取令牌并套用
		const themeWatch = new MutationObserver(applyTheme);
		themeWatch.observe(document.documentElement, {
			attributes: true,
			attributeFilter: ['data-theme']
		});
		$ctx.initDone += 1;
		if ($ctx.timeStart && $ctx.timeEnd) {
			// asked for before the chart existed
			void loadExplicit();
		}
		void loadSymbols().then(autoStart);
		const stopAgentUI = registerUIHandler({ ops: UI_OPS, run: runAgentCmd });
		return () => {
			stopAgentUI();
			// the shell may remount the page: nothing pending may load for this instance afterwards
			disposed = true;
			historyRequest++;
			datafeed.unsubscribe();
			stopSelection();
			themeWatch.disconnect();
			sizeWatch.disconnect();
			stopOhlcv();
			stopCommits();
			stopResize();
			clearTimeout(loadTimer);
			window.removeEventListener('resize', resize);
			kc.dispose(element);
		};
	});

	async function loadSymbols() {
		if ($ctx.loadingPairs || $save.allSymbols.length > 0) return;
		$ctx.loadingPairs = true;
		const symbols = await datafeed.getSymbols();
		$save.allSymbols = symbols;
		// the built-in default symbol may not exist in this runtime (e.g. no crypto market): start from its first
		// instrument. A symbol that was chosen is kept; only the untouched default is replaced.
		const cur = $save.symbol;
		if (
			symbols.length &&
			!cur.sid &&
			!cur.market &&
			!symbols.some((s) =>
				cur.sid
					? s.sid === cur.sid
					: s.ticker === cur.ticker && (!cur.market || s.market === cur.market)
			)
		) {
			$save.symbol = symbols[0];
		}
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch set, not reactive state
		const exgs = new Set<string>();
		symbols.forEach((s) => {
			if (s.exchange) {
				exgs.add(s.exchange);
			}
		});
		save.update((s) => {
			exgs.forEach((e) => {
				s.allExgs.add(e);
			});
			return s;
		});
		$ctx.loadingPairs = false;
	}

	async function loadKlineRange(
		symbol: SymbolInfo,
		period: Period,
		start_ms: number,
		stop_ms: number,
		loadMore: boolean = true
	) {
		const chartObj = $chart;
		if (!chartObj) return;
		const request = ++historyRequest;
		datafeed.unsubscribe();
		shownKey = loadKey();
		$ctx.rangeError = '';
		$ctx.loadingKLine = true;
		const strategy = page.url.searchParams.get('strategy');
		console.debug('loadKlineRange', { symbol, period, start_ms, stop_ms, strategy });
		const kdata = await datafeed.getHistoryKLineData({
			symbol,
			period,
			from: start_ms,
			to: stop_ms,
			strategy
		});
		if (request !== historyRequest) return;
		if (kdata.error) {
			// let the same selection be requested again
			shownKey = '';
			alerts.error(kdata.error);
		}
		const klines = kdata.data;
		if (klines.length > 0) {
			const pricePrec =
				GetNumberDotOffset(Math.min(klines[0].low, klines[klines.length - 1].low)) + 3;
			chartObj.setPrecision({ price: pricePrec, volume: 0 });
		}
		const hasMore = loadMore && klines.length > 0;
		chartObj.applyNewData(klines, hasMore);
		shown = { symbol: symbol.shortName || symbol.ticker, period: period.timeframe };
		avoidLegend();
		if (kdata.lays && kdata.lays.length > 0 && !!drawBarRef) {
			kdata.lays.forEach((o) => {
				drawBarRef!.addOverlay(o);
			});
		}
		$ctx.loadingKLine = false;
		// 触发K线加载完毕事件
		$ctx.klineLoaded += 1;
		if (klines.length) {
			const tf_msecs = TFToSecs(period.timeframe) * 1000;
			const curTime = new Date().getTime();
			const stop_ms = klines[klines.length - 1].timestamp + tf_msecs;
			if (stop_ms + tf_msecs > curTime) {
				// 加载的是最新的bar，则自动开启websocket监听
				datafeed.subscribe(symbol, (result) => {
					const kline = chartObj.getDataList();
					const last = kline[kline.length - 1];
					const lastBar: BarArr | null =
						last && last.timestamp
							? [last.timestamp, last.open, last.high, last.low, last.close, last.volume ?? 0]
							: null;
					const ohlcvArr = build_ohlcvs(result.bars, result.secs * 1000, tf_msecs, lastBar);
					// updateData appends a newer bar and replaces the bar of the same time
					ohlcvArr.forEach((bar) => chartObj.updateData(barToKLine(bar)));
				});
			}
		}
	}

	function loadKey() {
		const { symbol, period, dateStart, dateEnd } = get(save);
		return [symbol.exchange, symbol.market, symbol.ticker, symbol.sid, period.timeframe]
			.concat(dateStart.trim(), dateEnd.trim())
			.join('|');
	}

	/** Loads the range in the date inputs. `explicit` is the load button or Enter, which may repeat a load. */
	async function loadSaved(explicit: boolean) {
		clearTimeout(loadTimer);
		if (!$chart || disposed) return;
		// Leaving a changed input for the load button commits and clicks: one request is enough.
		if (loadKey() === shownKey && (!explicit || $ctx.loadingKLine)) {
			clearRangeError();
			return;
		}
		const range = resolveRange({
			startText: $save.dateStart,
			endText: $save.dateEnd,
			now: getUTCStamp(),
			tfMs: TFToSecs($save.period.timeframe) * 1000,
			maxBars: maxBarNum,
			parse: (text) => parseInputTime(text),
			defaultStart: (end) => adjustFromTo($save.period, end, batchNum)[0]
		});
		if (!range.ok) {
			$ctx.rangeError =
				range.error === 'reversed' ? m.kline_end_before_start() : m.kline_date_incomplete();
			if (explicit) alerts.error($ctx.rangeError);
			return;
		}
		if (range.cut) {
			alerts.warning(
				m.kline_range_cut({
					count: maxBarNum,
					end: fmtDateStr(range.end, undefined, $displayTimezone)
				})
			);
		}
		await loadKlineRange($save.symbol, $save.period, range.start, range.end, range.latest);
	}

	function clearRangeError() {
		ctx.update((c) => {
			c.rangeError = '';
			return c;
		});
	}

	/** An explicit request: the range set by a program in ctx, otherwise the date inputs. */
	async function loadExplicit() {
		clearTimeout(loadTimer);
		if (!$chart) return;
		const { timeStart, timeEnd } = $ctx;
		if (timeStart && timeEnd) {
			$ctx.timeStart = 0;
			$ctx.timeEnd = 0;
			await loadKlineRange($save.symbol, $save.period, timeStart, timeEnd);
		} else {
			await loadSaved(true);
		}
	}

	// A new instrument, period or date range reloads the chart. Switches in quick succession collapse
	// into one request, and the newest request supersedes a running one.
	let loadTimer: ReturnType<typeof setTimeout> | undefined;
	let shownKey = '';
	let disposed = false;
	let selected: { key: string; dates: string } | undefined;
	const selection = derived(save, () => loadKey());
	const stopSelection = selection.subscribe((key) => {
		const dates = `${get(save).dateStart}|${get(save).dateEnd}`;
		const previous = selected;
		selected = { key, dates };
		if (!previous || previous.key === key) return;
		clearTimeout(loadTimer);
		const typing = previous.dates !== dates;
		// a half-typed date leaves the chart and its live updates alone
		if (typing && !(settledDate(get(save).dateStart) && settledDate(get(save).dateEnd))) {
			clearRangeError();
			return;
		}
		loadTimer = setTimeout(() => void loadSaved(false), typing ? typingDelay : autoLoadDelay);
	});

	/** Drops pending and running loads, for bars that come from somewhere else (an opened file). */
	function holdLoads(name: string) {
		shown = { symbol: name, period: get(save).period.timeframe };
		clearTimeout(loadTimer);
		historyRequest++;
		datafeed.unsubscribe();
		shownKey = loadKey();
		$ctx.loadingKLine = false;
		$ctx.rangeError = '';
	}
	setContext('holdLoads', holdLoads);

	// First load of the page. The address wins over the saved state.
	async function autoStart() {
		// something else (a deep link of the page, the assistant) has already asked for data
		if (disposed || !autoLoad || historyRequest > 0) return;
		const { pair, tf, start_ms, end_ms } = deepLink ?? {};
		let symbol = $save.symbol;
		if (pair) {
			const found = findSymbol($save.allSymbols, pair, $save.symbol);
			if (!found) {
				alerts.error(`${m.bt_symbol_not_found()}: ${pair}`);
				return;
			}
			symbol = found;
		}
		if (pair || tf || start_ms || end_ms) {
			save.update((c) => {
				c.symbol = symbol;
				if (tf && TIMEFRAME_PATTERN.test(tf)) c.period = makePeriod(tf);
				if (start_ms || end_ms) {
					c.dateStart = start_ms ? fmtDateStr(start_ms, 'YYYYMMDD', $displayTimezone) : '';
					c.dateEnd = end_ms ? fmtDateStr(end_ms + 86400000, 'YYYYMMDD', $displayTimezone) : '';
				}
				return c;
			});
		}
		// Scheduled rather than called: the dashboard shell remounts the page once while the account
		// settles, and the discarded chart must not send a request of its own.
		clearTimeout(loadTimer);
		loadTimer = setTimeout(() => void loadSaved(false), autoLoadDelay);
	}

	// 套用当前界面主题的图表配色，用户在设置里保存的样式覆盖其上
	function applyTheme() {
		const palette = chartPalette(true);
		if (
			$save.theme !== palette.theme ||
			$save.colorLong !== palette.up ||
			$save.colorShort !== palette.down
		) {
			save.update((s) => {
				s.theme = palette.theme;
				// 加载新指标时使用的默认多空颜色
				s.colorLong = palette.up;
				s.colorShort = palette.down;
				return s;
			});
		}
		const styles = getThemeStyles();
		_.merge(styles, $state.snapshot($save.styles));
		$chart?.setStyles(styles);
		lastLineShown = _.get(styles, 'candle.priceMark.last.line.show') !== false;
		avoidLegend();
	}

	// 最新价超出可见价格区间时，klinecharts 把最新价虚线钳在图表顶部，正好穿过左上角的 OHLC 悬浮信息。
	// 这时隐藏虚线，只保留价格轴上的最新价标签；回到可见区间后恢复。
	let lastLineShown = true;
	let legendCheck: ReturnType<typeof setTimeout> | undefined;
	function avoidLegend() {
		// 等数据载入引起的价格轴重新布局完成后再改样式：klinecharts 的画布在同一帧里收到重绘请求时会丢掉尺寸更新，轴文字会被拉伸
		clearTimeout(legendCheck);
		legendCheck = setTimeout(() => {
			const obj = $chart;
			if (!obj) return;
			const list = obj.getDataList();
			const last = list[list.length - 1];
			const height = obj.getSize('candle_pane', kc.DomPosition.Main)?.height ?? 0;
			if (!last || !height) return;
			const y = (
				obj.convertToPixel(
					{ value: last.close },
					{ paneId: 'candle_pane' }
				) as Partial<kc.Coordinate>
			).y;
			if (typeof y !== 'number' || !Number.isFinite(y)) return;
			const wanted =
				_.get($state.snapshot($save.styles), 'candle.priceMark.last.line.show') !== false;
			const show = wanted && y > Math.max(height * 0.05, 40);
			if (show === lastLineShown) return;
			lastLineShown = show;
			obj.setStyles({ candle: { priceMark: { last: { line: { show } } } } });
		}, 300);
	}

	const timespan = derived(save, ($save) => $save.period.timespan);
	$effect(() => {
		if (!$chart) return;
		$chart.setCustomApi({ formatDate: makeFormatDate($timespan, $displayTimezone) });
		$chart.setTimezone($displayTimezone);
	});

	// 监听数据加载动作
	const fireOhlcv = derived(ctx, ($ctx) => $ctx.fireOhlcv);
	let historyRequest = 0;
	let subscribed = false;
	const stopOhlcv = fireOhlcv.subscribe(() => {
		if (!subscribed) {
			subscribed = true;
			return;
		}
		void loadExplicit();
	});

	const commits = derived(ctx, ($ctx) => $ctx.commitDates);
	let committed: number | undefined;
	const stopCommits = commits.subscribe((count) => {
		if (committed !== undefined && count !== committed) void loadSaved(false);
		committed = count;
	});

	const fireResize = derived(ctx, ($ctx) => $ctx.fireResize);
	const stopResize = fireResize.subscribe(() => {
		$chart?.resize();
	});

	// ---- 助手 ui_cmd：只做展示，不触发交易；绘制内容统一放在 AGENT_GROUP，clear 时整体移除 ----
	let agentInds: string[] = [];

	function agentClear() {
		$chart?.removeOverlay({ groupId: AGENT_GROUP });
		agentInds.forEach((id) => $chart?.removeIndicator({ id }));
		agentInds = [];
	}

	function waitKlineLoaded(since: number, ms = 8000): Promise<boolean> {
		return new Promise((resolve) => {
			const t0 = Date.now();
			const timer = setInterval(() => {
				const loaded = get(ctx).klineLoaded > since;
				if (loaded || Date.now() - t0 > ms) {
					clearInterval(timer);
					resolve(loaded);
				}
			}, 50);
		});
	}

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	async function agentNavigate(args: Record<string, any>): Promise<UIOutcome> {
		const tf = typeof args.tf === 'string' ? args.tf : '';
		const text = typeof args.symbol === 'string' ? args.symbol.trim() : '';
		if ((tf && !TIMEFRAME_PATTERN.test(tf)) || (!tf && !text && !args.range))
			return { applied: false, reason: 'invalid_args' };
		if ($save.allSymbols.length === 0) await loadSymbols();
		let info = $save.symbol;
		if (text) {
			const found = findSymbol($save.allSymbols, text, $save.symbol, args);
			if (!found) return { applied: false, reason: 'symbol_not_found' };
			info = found;
		}
		const period = tf ? makePeriod(tf) : $save.period;
		const end = finite(args.range?.end_ms) ?? Date.now();
		const start = finite(args.range?.start_ms) ?? adjustFromTo(period, end, batchNum)[0];
		if (!(start < end)) return { applied: false, reason: 'invalid_args' };
		const [from, to] = clampRange(start, end, period.secs, maxBarNum);
		if (info.ticker !== $save.symbol.ticker) agentClear();
		const since = get(ctx).klineLoaded;
		save.update((c) => {
			c.symbol = info;
			c.period = period;
			c.dateStart = fmtDateStr(from, 'YYYYMMDD', $displayTimezone);
			c.dateEnd = fmtDateStr(to + 86400000, 'YYYYMMDD', $displayTimezone);
			return c;
		});
		ctx.update((c) => {
			c.timeStart = from;
			c.timeEnd = to;
			c.fireOhlcv += 1;
			return c;
		});
		const ok = await waitKlineLoaded(since);
		return {
			applied: ok,
			reason: ok ? undefined : 'load_timeout',
			detail: `${info.ticker} ${period.timeframe}`
		};
	}

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	function agentAddOverlay(args: Record<string, any>): UIOutcome {
		const chartObj = $chart;
		if (!chartObj) return { applied: false, reason: 'no_chart' };
		const bars = chartObj.getDataList();
		if (!bars.length) return { applied: false, reason: 'no_data' };
		const marks = buildMarkers(args.markers, bars, {
			long: $save.colorLong,
			short: $save.colorShort
		});
		const shapes = buildOverlays(args.overlays, bars);
		const lines = buildSeries(args.series, bars);
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		marks.items.concat(shapes.items).forEach((o) => chartObj.createOverlay(o as any));
		lines.items.forEach((line) => {
			const id = chartObj.createIndicator(
				{
					name: AGENT_SERIES_INDICATOR,
					shortName: line.name,
					extendData: line.values
				},
				line.pane === 'main',
				line.pane === 'main' ? { id: 'candle_pane' } : { height: 86, minHeight: 64 }
			);
			if (id) agentInds.push(id);
		});
		const drawn = marks.items.length + shapes.items.length + lines.items.length;
		const skipped = marks.skipped + shapes.skipped + lines.skipped;
		return {
			applied: drawn > 0,
			reason: drawn > 0 ? undefined : 'nothing_drawn',
			detail: `drawn ${drawn}, skipped ${skipped}`
		};
	}

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	function agentHighlight(args: Record<string, any>): UIOutcome {
		const chartObj = $chart;
		if (!chartObj) return { applied: false, reason: 'no_chart' };
		const spec = buildHighlight(args, chartObj.getDataList());
		if (!spec) return { applied: false, reason: 'out_of_range' };
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		chartObj.createOverlay(spec as any);
		chartObj.scrollToTimestamp(spec.points[0].timestamp);
		return { applied: true };
	}

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	function agentWatchlist(args: Record<string, any>): UIOutcome {
		const wanted: string[] = Array.isArray(args.symbols)
			? args.symbols.filter((v: unknown) => typeof v === 'string').slice(0, 50)
			: [];
		const found = wanted
			.map((t) => findSymbol($save.allSymbols, t, $save.symbol))
			.filter((v): v is SymbolInfo => !!v);
		if (!found.length) return { applied: false, reason: 'symbol_not_found' };
		save.update((c) => {
			c.curSymbols = _.uniqBy(found, (s) => `${s.exchange}/${s.market}/${s.ticker}`);
			return c;
		});
		return { applied: true, detail: `${found.length}/${wanted.length}` };
	}

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	async function runAgentCmd(op: string, args: Record<string, any>): Promise<UIOutcome> {
		switch (op) {
			case 'navigate':
				return agentNavigate(args);
			case 'addOverlay':
				return agentAddOverlay(args);
			case 'highlight':
				return agentHighlight(args);
			case 'setWatchlist':
				return agentWatchlist(args);
			case 'clear':
				agentClear();
				return { applied: true };
		}
		return { applied: false, reason: 'ui_op_unsupported' };
	}

	function pickWatch(item: SymbolInfo) {
		$save.symbol = item;
	}

	export function getChart(): Nullable<kc.Chart> {
		return $chart;
	}
</script>

<div class="kline-main {className}" onclick={() => ($ctx.clickChart += 1)}>
	<MenuBar {homeLink} onTable={() => (showTable = true)} />
	{#if $save.curSymbols?.length}
		<div class="agent-watch" role="group" aria-label={m.sc_watchlist()}>
			{#each $save.curSymbols as item (`${item.exchange}/${item.market}/${item.ticker}`)}
				<button
					type="button"
					class="btn btn-ghost btn-xs"
					class:btn-active={item.ticker === $save.symbol.ticker}
					onclick={() => pickWatch(item)}>{item.shortName ?? item.ticker}</button
				>
			{/each}
			<button
				type="button"
				class="btn btn-ghost btn-xs btn-square"
				aria-label={m.sc_watchlist_clear()}
				title={m.sc_watchlist_clear()}
				onclick={() => {
					$save.curSymbols = [];
				}}>×</button
			>
		</div>
	{/if}
	<div class="kline-content">
		{#if $save.showDrawBar}
			<DrawBar bind:this={drawBarRef} />
		{/if}
		<div
			bind:this={chartRef}
			class="kline-widget"
			role="application"
			aria-label={m.kline()}
			aria-describedby={summaryId}
			onkeydown={(e) => e.key === 'Delete' && drawBarRef?.clickRemove()}
		></div>
	</div>
	<ChartSummary
		id={summaryId}
		chart={$chart}
		symbol={shown?.symbol ?? ($save.symbol.shortName || $save.symbol.ticker)}
		period={shown?.period ?? $save.period.timeframe}
		bind:show={showTable}
	/>
</div>

<style>
	.kline-main {
		flex: 1;
		display: flex;
		flex-direction: column;
		position: relative;
		min-width: 0;
		min-height: 0;
		color: var(--color-base-content);
		background-color: var(--color-base-100);
	}

	.agent-watch {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.25rem;
		padding: 0.25rem 0.5rem;
		border-bottom: 1px solid var(--color-base-300);
	}

	.kline-content {
		flex: 1;
		display: flex;
		flex-direction: row;
		width: 100%;
		min-height: 0;
	}

	.kline-widget {
		flex: 1;
		min-width: 0;
		min-height: 0;
		overflow: hidden;
	}

	/* 指标标题旁的图标（显示、隐藏、设置、移除）由 klinecharts 以字体方式绘制 */
	@font-face {
		font-family: 'icomoon';
		src: url('/fonts/icomoon.eot?f4efml');
		src:
			url('/fonts/icomoon.eot?f4efml#iefix') format('embedded-opentype'),
			url('/fonts/icomoon.ttf?f4efml') format('truetype'),
			url('/fonts/icomoon.woff?f4efml') format('woff'),
			url('/fonts/icomoon.svg?f4efml#icomoon') format('svg');
		font-weight: normal;
		font-style: normal;
		font-display: block;
	}
</style>
