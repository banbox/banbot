type ReceiptScope = { url: string; account: string; token: string };

export function createReceiptSession() {
	let scope: ReceiptScope | undefined;
	let generation = 0;
	return {
		select(next?: ReceiptScope) {
			if (
				scope?.url === next?.url &&
				scope?.account === next?.account &&
				scope?.token === next?.token
			)
				return false;
			scope = next && { url: next.url, account: next.account, token: next.token };
			generation++;
			return true;
		},
		capture() {
			const started = generation;
			return () => generation === started;
		}
	};
}

interface OperationResult {
	code: number;
	idempotent?: unknown;
	closeNum?: unknown;
	failNum?: unknown;
	doneNum?: unknown;
	errMsg?: unknown;
	serverMessage?: unknown;
}

export interface OperationReceipt {
	status: 'success' | 'warning' | 'error' | 'forbidden';
	replayed?: boolean;
	counts?: { close: number; fail: number; filled: number };
	/** why the server refused, when it may be shown */
	reason?: string;
}

// The statuses of a refused request (web/mcp Classify): their message states what the user must change.
// Internal failures (5xx) keep their text on the server.
const refusals = new Set([400, 404, 409, 429]);

function shown(value: unknown) {
	const text = typeof value === 'string' ? value.trim() : '';
	return text ? { reason: text.length > 200 ? `${text.slice(0, 200)}…` : text } : {};
}

function count(value: unknown) {
	return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

export function operationReceipt(result: OperationResult, closing = false): OperationReceipt {
	if (result.code !== 200) {
		if (result.code === 401 || result.code === 403) return { status: 'forbidden' };
		return { status: 'error', ...(refusals.has(result.code) ? shown(result.serverMessage) : {}) };
	}
	const replayed = result.idempotent === true;
	if (!closing) return { status: 'success', replayed };
	const counts = {
		close: count(result.closeNum),
		fail: count(result.failNum),
		filled: count(result.doneNum)
	};
	const failed = counts.fail > 0 || Boolean(result.errMsg);
	return {
		status: failed ? (counts.close > 0 ? 'warning' : 'error') : 'success',
		replayed,
		counts,
		...shown(result.errMsg)
	};
}
