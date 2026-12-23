import type { Period, SymbolInfo, BanInd } from './types';
import * as m from '$lib/paraglide/messages.js';

export type SaveInd = {
	name: string;
	pane_id: string;
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	params?: any[];
};

const local_mains = ['MA', 'EMA', 'SMA', 'BOLL', 'SAR', 'BBI'] as const;
const local_subs = [
	'VOL',
	'MACD',
	'KDJ',
	'RSI',
	'BIAS',
	'BRAR',
	'CCI',
	'DMI',
	'CR',
	'PSY',
	'DMA',
	'TRIX',
	'OBV',
	'VR',
	'WR',
	'MTM',
	'EMV',
	'SAR',
	'ROC',
	'PVT',
	'AO'
] as const;

export class ChartCtx {
	editPaneId: string;
	editIndName: string;
	modalIndCfg: boolean;

	fireOhlcv: number; // 触发ohlcv加载
	klineLoaded: number; // 新的k线加载完成时+1
	cloudIndLoaded: number; // 云指标加载完成时+1
	initDone: number; // 初始化完成时+1
	clickChart: number; // 点击图表时+1

	loadingKLine: boolean; // K线加载中
	loadingPairs: boolean; // 品种加载中

	timeStart: number;
	timeEnd: number;

	commitDates: number; // a date input was committed
	rangeError: string; // why the date range in the inputs is not loaded

	fireResize: number;

	allInds: BanInd[];

	constructor() {
		this.editPaneId = '';
		this.editIndName = '';
		this.modalIndCfg = false;

		this.fireOhlcv = 0;
		this.klineLoaded = 0;
		this.cloudIndLoaded = 0;
		this.initDone = 0;
		this.clickChart = 0;

		this.loadingKLine = false;
		this.loadingPairs = false;

		this.timeEnd = 0;
		this.timeStart = 0;

		this.commitDates = 0;
		this.rangeError = '';

		this.fireResize = 0;

		this.allInds = [];

		for (const name of local_mains) {
			const title = `${name} (${m[name]()})`;
			this.allInds.push({ name, title, cloud: false, is_main: true });
		}
		for (const name of local_subs) {
			const title = `${name} (${m[name]()})`;
			this.allInds.push({ name, title, cloud: false, is_main: false });
		}
	}
}

export class ChartSave {
	showDrawBar: boolean;

	period: Period;
	symbol: SymbolInfo;

	dateStart: string;
	dateEnd: string;
	/** absent in saved state whose dates were filled in automatically at first use */
	rangeVersion?: number;

	curSymbols: SymbolInfo[];
	allSymbols: SymbolInfo[];
	allExgs: Set<string>;

	colorLong: string;
	colorShort: string;

	saveInds: Record<string, SaveInd>;

	key: string;
	theme: string;

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	styles: Record<string, any>;
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	options: Record<string, any>;

	constructor() {
		this.showDrawBar = true;

		this.symbol = { name: 'BTC/USDT.P', ticker: 'BTC/USDT:USDT', exchange: 'binance' };
		this.period = { multiplier: 1, timespan: 'day', timeframe: '1d', secs: 86400 };

		// empty: the newest bars, kept up to date
		this.dateStart = '';
		this.dateEnd = '';
		this.rangeVersion = 2;

		this.curSymbols = [];
		this.allSymbols = [];
		this.allExgs = new Set();

		this.colorLong = '#0000FF';
		this.colorShort = '#FF0000';

		this.saveInds = {};

		this.key = '';
		this.theme = 'default';

		this.styles = {};
		this.options = {};
	}
}
