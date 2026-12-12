import type { BotAccount } from './types';

const detailPaths = [
	'/dash/board',
	'/dash/strat_job',
	'/dash/order',
	'/dash/exec',
	'/dash/risk',
	'/dash/series',
	'/dash/inspect',
	'/dash/audit',
	'/dash/log'
] as const;

type DetailPath = (typeof detailPaths)[number];

type InspectionItem = {
	code: string;
	count: number;
	path?: DetailPath;
};

type InspectionReport = {
	node: string;
	account: string;
	snapshot_at: string;
	summary?: string;
	findings: InspectionItem[];
	unavailable: InspectionItem[];
};

export type InspectionState =
	| { state: 'loading' | 'no-account' | 'unregistered' | 'unavailable' | 'error' }
	| { state: 'report'; report: InspectionReport };

export function resolveInspectionAccount(
	link: { origin: string; searchParams: Pick<URLSearchParams, 'getAll'> },
	active: BotAccount,
	registered: readonly BotAccount[]
): BotAccount | undefined {
	const [account, ...duplicates] = link.searchParams.getAll('account');
	if (account === undefined) return active;
	if (!account || duplicates.length) return undefined;

	return registered.find((candidate) => {
		if (candidate.account !== account || !candidate.token) return false;
		const robot = URL.parse(candidate.url);
		return (
			robot?.origin === link.origin &&
			robot.pathname === '/' &&
			!robot.search &&
			!robot.hash &&
			!robot.username &&
			!robot.password
		);
	});
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseItems(value: unknown): InspectionItem[] | null {
	if (value === null) return [];
	if (!Array.isArray(value)) return null;
	const items: InspectionItem[] = [];
	for (const item of value) {
		if (
			!isRecord(item) ||
			typeof item.code !== 'string' ||
			!item.code ||
			typeof item.count !== 'number' ||
			!Number.isSafeInteger(item.count) ||
			item.count < 0
		) {
			return null;
		}
		const path = detailPaths.find((path) => path === item.path);
		items.push({ code: item.code, count: item.count, path });
	}
	return items;
}

export function readInspectionResult(response: unknown, account: string): InspectionState {
	if (!isRecord(response) || response.code !== 200) return { state: 'error' };
	if (response.available === false) return { state: 'unavailable' };
	if (response.available !== true || !isRecord(response.report)) return { state: 'error' };

	const { node, account: reportAccount, snapshot_at, summary } = response.report;
	const findings = parseItems(response.report.findings);
	const unavailable = parseItems(response.report.unavailable);
	if (
		typeof node !== 'string' ||
		!node ||
		reportAccount !== account ||
		typeof snapshot_at !== 'string' ||
		!Number.isFinite(Date.parse(snapshot_at)) ||
		!findings ||
		!unavailable
	) {
		return { state: 'error' };
	}

	const report: InspectionReport = { node, account, snapshot_at, findings, unavailable };
	if (typeof summary === 'string') {
		const text = summary.slice(0, 1024);
		if (text.trim()) report.summary = text;
	}
	return { state: 'report', report };
}
