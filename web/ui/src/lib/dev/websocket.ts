import { site } from '$lib/stores/site';
import { get } from 'svelte/store';
import type { DevFrame } from '$lib/ws.gen';

let ws: WebSocket | undefined;
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
const callbacks: Record<string, (res: Record<string, any>) => void> = {};
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
const listeners: Record<string, ((res: Record<string, any>) => void)[]> = {};
const btPrgs: Record<number, number> = {};
let msgId = 0;
let retryTimer: ReturnType<typeof setTimeout> | undefined;
let retries = 0;

/**
 * 添加消息监听器
 * @param key 监听器key
 * @param callback 回调函数
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export function addListener(key: string, callback: (res: Record<string, any>) => void) {
	if (!listeners[key]) {
		listeners[key] = [];
	}
	listeners[key].push(callback);
}

/**
 * 初始化WebSocket连接
 * @param cb 连接成功后的回调函数
 */
export function initWsConn(cb?: () => void) {
	if (ws?.readyState === WebSocket.OPEN || ws?.readyState === WebSocket.CONNECTING) return;
	clearTimeout(retryTimer);

	const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws';
	let host = get(site).apiHost;
	if (!host) {
		host = location.host;
	} else {
		host = host.replace(/^https?:\/\//, '');
	}

	const path = '/api/dev/ws';
	const wsUrl = `${protocol}://${host}${path}`;
	ws = new WebSocket(wsUrl);

	ws.onopen = () => {
		retries = 0;
		console.log(`WebSocket ${path} connected`);
		cb?.();
		sendWsMsg({ action: 'status' });
	};

	ws.onmessage = (event) => {
		try {
			const frame = JSON.parse(event.data) as DevFrame;
			// 如果响应中包含id，则调用对应的回调函数
			if (frame.id && callbacks[frame.id]) {
				callbacks[frame.id](frame);
				delete callbacks[frame.id];
			}
			switch (frame.topic) {
				case 'status':
					site.update((s) => {
						Object.assign(s, frame.data);
						return s;
					});
					break;
				case 'heavyPrg':
					site.update((s) => {
						s.heavyName = frame.data.name;
						s.heavyProgress = frame.data.progress;
						return s;
					});
					break;
				case 'btPrg': {
					const { taskId, progress } = frame.data;
					const key = `btPrg_${taskId}`;
					if (listeners[key]) {
						listeners[key].forEach((callback) => callback(frame.data));
					}
					if (progress >= 0.99999) {
						delete btPrgs[taskId];
					} else {
						btPrgs[taskId] = progress;
					}
					const siteShot = get(site);
					if (siteShot.heavyName == '' || siteShot.heavyName == 'backtest') {
						let done = 0;
						for (const prg of Object.values(btPrgs)) {
							done += prg;
						}
						const total = Object.keys(btPrgs).length;
						let name = 'backtest';
						if (total == 0) {
							done = 0;
							name = '';
						}
						site.update((s) => {
							s.heavyName = name;
							s.heavyProgress = done / total;
							return s;
						});
					}
					break;
				}
				case 'error':
					console.warn(`ws dev error:`, frame.data);
					break;
				default:
					console.log(`ws dev unknown msg:`, frame);
			}
		} catch (err) {
			console.error(`Failed to parse WebSocket ${path} message:`, err);
		}
	};

	ws.onerror = (error) => {
		console.error(`WebSocket ${path} error:`, error);
	};

	ws.onclose = () => {
		console.log(`WebSocket ${path} disconnected`);
		// the progress and build state belonged to the old process
		site.update((s) => {
			s.heavyName = '';
			s.heavyProgress = 0;
			s.building = false;
			return s;
		});
		for (const taskId of Object.keys(btPrgs)) delete btPrgs[Number(taskId)];
		// the server restarts on rebuild and upgrades: reconnect, backing off to 30s
		retryTimer = setTimeout(() => initWsConn(cb), Math.min(1000 * 2 ** retries++, 30000));
	};
}

/**
 * 发送WebSocket消息
 * @param msg 要发送的消息对象
 * @param cb 接收响应的回调函数
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export function sendWsMsg(msg: Record<string, any>, cb?: (res: Record<string, any>) => void) {
	if (!ws || ws.readyState !== WebSocket.OPEN) {
		console.error('WebSocket is not connected');
		return;
	}

	// 为消息添加唯一ID
	const id = `msg_${++msgId}`;
	const message = { ...msg, id };

	if (cb) {
		callbacks[id] = cb;
	}

	ws.send(JSON.stringify(message));
}
