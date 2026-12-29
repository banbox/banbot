import type {
	Datafeed,
	SymbolInfo,
	BarArr,
	DatafeedWatchCallback,
	KData,
	GetKlineArgs
} from './types';
import { getApi } from '../netio';
import { site } from '$lib/stores/site';
import { get } from 'svelte/store';
import { acc } from '$lib/dash/store';
import { chartToken, ohlcvSocketOptions } from './auth';
import type { LiveFrame } from '$lib/ws.gen';

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
function seriesToBar(row: any): BarArr {
	const values = row.Values ?? row.values ?? {};
	return [
		row.TimeMS ?? row.timeMS ?? row.time_ms,
		values.open,
		values.high,
		values.low,
		values.close,
		values.volume ?? 0
	];
}

export default class MyDatafeed implements Datafeed {
	private _ws?: WebSocket;
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	private listens: Record<string, any> = {};

	async getHistoryKLineData({ symbol, period, from, to, strategy }: GetKlineArgs): Promise<KData> {
		const query = {
			symbol: symbol.ticker,
			timeframe: period.timeframe,
			sid: symbol.sid,
			market: symbol.market,
			from,
			to,
			strategy
		};
		const rsp = await getApi('/kline/hist', query);
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		const kline_data = (rsp.data || []).map((data: any) => ({
			timestamp: data[0],
			open: data[1],
			high: data[2],
			low: data[3],
			close: data[4],
			volume: data[5]
		}));
		const error = rsp.code === 200 ? undefined : (rsp.msg as string) || `HTTP ${rsp.code}`;
		return await { data: kline_data, lays: rsp.overlays ?? [], error };
	}

	async getSymbols(): Promise<SymbolInfo[]> {
		const rsp = await getApi(`/kline/symbols`);
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		return await (rsp.data || []).map((data: any) => ({
			ticker: data.symbol,
			name: data.symbol,
			shortName: data.short_name,
			sid: data.sid,
			market: data.market,
			exchange: data.venue,
			type: data.type,
			logo: ''
		}));
	}

	watch(key: string, callback: DatafeedWatchCallback) {
		if (!this._ws) return;
		this._ws?.send(
			JSON.stringify({
				action: 'watch',
				key: key
			})
		);
		this.listens[key] = callback;
	}

	subscribe(symbol: SymbolInfo, callback: DatafeedWatchCallback): void {
		this.unsubscribe();
		const { apiHost, liveChart } = get(site);
		const token = chartToken(liveChart, apiHost, get(acc));
		const { url, protocols } = ohlcvSocketOptions(apiHost, window.location.origin, token);
		const socket = (this._ws = new WebSocket(url, protocols));
		socket.onopen = () => {
			socket.send(
				JSON.stringify({
					action: 'subscribe',
					sid: symbol.sid,
					market: symbol.market,
					symbol: symbol.ticker
				})
			);
		};
		let last_bar: BarArr | null = null;
		socket.onmessage = (event) => {
			const frame = JSON.parse(event.data) as LiveFrame;
			const action = frame.topic;
			if (frame.topic == 'series') {
				if (!frame.data.series?.length) return;
				// eslint-disable-next-line @typescript-eslint/no-explicit-any -- the callback receives the rows plus the converted bars
				const result: any = { ...frame.data };
				result.bars = result.series.map(seriesToBar);
				const first = result.bars[0] as BarArr;
				if (last_bar && first[0] == last_bar[0]) {
					// 如果和上一个推送的bar时间戳相同，则认为是其更新，减去上一个的volume，避免调用方错误累加
					first[5] -= last_bar[5];
				}
				last_bar = result.bars[result.bars.length - 1];
				callback(result);
			} else {
				const cb = Object.hasOwn(this.listens, action) ? this.listens[action] : undefined;
				if (typeof cb === 'function') {
					cb(frame.data);
				} else {
					console.error('unknown msg:', event);
				}
			}
		};
	}

	unsubscribe(): void {
		const socket = this._ws;
		if (!socket) return;
		this._ws = undefined;
		this.listens = {};
		socket.onopen = null;
		socket.onmessage = null;
		socket.close();
	}
}
