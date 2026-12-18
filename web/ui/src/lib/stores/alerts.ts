import { writable } from 'svelte/store';

export type AlertType = 'info' | 'success' | 'warning' | 'error';

export interface AlertMessage {
	type: AlertType;
	text: string;
	/** 自动关闭的秒数；0 表示不自动关闭，只能手动关闭 */
	secs: number;
	id: number;
	/** 相同 type+text 的重复次数 */
	count: number;
}

/**
 * 默认停留时长：success/info 3 秒，warning 5 秒，
 * error 至少 6 秒并随文字变长（约每 15 字 1 秒），最多 30 秒。
 */
export function defaultAlertSecs(type: AlertType, text: string): number {
	if (type === 'error') return Math.min(30, Math.max(6, Math.ceil(text.length / 15)));
	if (type === 'warning') return 5;
	return 3;
}

export function createAlertStore() {
	const { subscribe, update } = writable<AlertMessage[]>([]);
	let nextId = 1;
	const timers = new Map<number, ReturnType<typeof setTimeout>>();
	const waits = new Map<number, number>();

	function clearTimer(id: number) {
		const timer = timers.get(id);
		if (timer !== undefined) clearTimeout(timer);
		timers.delete(id);
	}
	function schedule(id: number, secs: number) {
		clearTimer(id);
		if (secs <= 0) return;
		timers.set(
			id,
			setTimeout(() => removeAlert(id), secs * 1000)
		);
	}
	function removeAlert(id: number) {
		clearTimer(id);
		waits.delete(id);
		update((list) => list.filter((item) => item.id !== id));
	}

	// secs 省略时按类型与文字长度取默认值；传 0 表示不自动关闭
	function addAlert(type: AlertType, text: string, secs?: number) {
		const wait = secs ?? defaultAlertSecs(type, text);
		let dupId = 0;
		update((list) => {
			const dup = list.find((item) => item.type === type && item.text === text);
			if (!dup) {
				const id = nextId++;
				dupId = id;
				waits.set(id, wait);
				schedule(id, wait);
				return [...list, { type, text, secs: wait, id, count: 1 }];
			}
			dupId = dup.id;
			waits.set(dup.id, wait);
			schedule(dup.id, wait);
			return list.map((item) => (item.id === dup.id ? { ...item, count: item.count + 1 } : item));
		});
		return dupId;
	}
	/** 鼠标悬停或键盘聚焦时暂停计时 */
	function pause(id: number) {
		clearTimer(id);
	}
	/** 离开后重新计时（至少 2 秒，让用户读完） */
	function resume(id: number) {
		const secs = waits.get(id);
		if (secs !== undefined) schedule(id, Math.max(2, secs));
	}
	return {
		subscribe,
		addAlert,
		error: (text: string, secs?: number) => addAlert('error', text, secs),
		success: (text: string, secs?: number) => addAlert('success', text, secs),
		warning: (text: string, secs?: number) => addAlert('warning', text, secs),
		info: (text: string, secs?: number) => addAlert('info', text, secs),
		removeAlert,
		pause,
		resume
	};
}

export const alerts = createAlertStore();
