import { $fetch, type FetchError } from 'ofetch';
import { parseChallenge, type PowChallenge } from './pow';
import {
	classifyLoginError,
	parseRetryAfter,
	parseAuthOptions,
	NO_AUTH_OPTIONS,
	buildLoginBody,
	type AuthOptions,
	type LoginError
} from './connect';
import type { BotTicket } from './types';

export type { AuthOptions } from './connect';

/** 读取机器人的登录选项。旧版本机器人没有该接口（404）：视为未启用验证码；失败不抛错。 */
export async function fetchAuthOptions(base: string, signal?: AbortSignal): Promise<AuthOptions> {
	try {
		const body = await $fetch<unknown>(`${base}/api/auth_options`, {
			retry: 0,
			timeout: 6000,
			signal
		});
		return parseAuthOptions(body);
	} catch (e) {
		const err = e as FetchError;
		// 404 等 HTTP 应答说明地址可达，只是没有这个接口
		return { ...NO_AUTH_OPTIONS, reachable: !!err.response };
	}
}

export type ChallengeResult =
	| { ok: true; challenge: PowChallenge }
	| { ok: false; kind: 'limited' | 'failed'; retryAfter?: number };

/** 取一道工作量证明题。429 是颁发限速（带 Retry-After），其余失败统一为 failed。 */
export async function fetchChallenge(base: string): Promise<ChallengeResult> {
	try {
		const body = await $fetch<unknown>(`${base}/api/captcha_challenge`, {
			retry: 0,
			timeout: 8000,
			headers: { 'Cache-Control': 'no-store' }
		});
		const challenge = parseChallenge(body);
		return challenge ? { ok: true, challenge } : { ok: false, kind: 'failed' };
	} catch (e) {
		const err = e as FetchError;
		const status = err.response?.status ?? err.status;
		if (status === 429)
			return {
				ok: false,
				kind: 'limited',
				retryAfter: parseRetryAfter(err.response?.headers?.get('retry-after'))
			};
		return { ok: false, kind: 'failed' };
	}
}

let hosted: Promise<boolean> | undefined;
/** 当前页面是否由一台实盘机器人自己提供（开发端没有 auth_options，返回 false）。结果按页面缓存，失败静默。 */
export function detectHostedBot(origin: string): Promise<boolean> {
	hosted ??= fetchAuthOptions(origin)
		.then((o) => o.isBot)
		.catch(() => false);
	return hosted;
}

/** Loosely typed /api/login body; every field is validated before use. */
interface LoginResponse {
	code?: number;
	name?: unknown;
	token?: unknown;
	env?: unknown;
	markets?: Array<{ label?: unknown } | null>;
	accounts?: Record<string, string>;
}

export interface LoginData {
	name: string;
	token: string;
	env: string;
	market: string;
	accounts: Record<string, string>;
}

export type LoginOutcome = { ok: true; data: LoginData } | { ok: false; error: LoginError };

/** 登录机器人。错误响应是纯文本，状态码、正文和 Retry-After 都从 ofetch 的错误对象里取。 */
export async function loginBot(
	base: string,
	username: string,
	password: string,
	proof?: { pow?: string; turnstile?: string }
): Promise<LoginOutcome> {
	const body = buildLoginBody(username, password, proof);
	try {
		const data = await $fetch<LoginResponse>(`${base}/api/login`, {
			method: 'POST',
			body,
			retry: 0,
			timeout: 15000
		});
		if (data && typeof data === 'object' && data.code !== undefined && data.code !== 200) {
			return { ok: false, error: classifyLoginError(Number(data.code), data) };
		}
		if (!data || typeof data !== 'object' || typeof data.token !== 'string' || !data.token) {
			return { ok: false, error: { kind: 'unknown', detail: 'unexpected response' } };
		}
		return {
			ok: true,
			data: {
				name: String(data.name ?? ''),
				token: data.token,
				env: String(data.env ?? ''),
				// labels of the bot's markets, e.g. "crypto,us_stock"
				market: [
					...new Set(
						(Array.isArray(data.markets) ? data.markets : []).map((item) =>
							String(item?.label ?? '')
						)
					)
				]
					.filter(Boolean)
					.join(','),
				accounts: data.accounts && typeof data.accounts === 'object' ? data.accounts : {}
			}
		};
	} catch (e) {
		const err = e as FetchError;
		return {
			ok: false,
			error: classifyLoginError(
				err.response?.status ?? err.status,
				err.data,
				err.response?.headers?.get('retry-after')
			)
		};
	}
}

export type BotLink = 'ok' | 'relogin' | 'offline';
export interface BotProbe {
	link: BotLink;
	running?: boolean;
}

/** 用保存的 token 探测一台机器人：401 表示需要重新登录，没有应答表示不通。不改动任何全局状态。 */
export async function probeBot(ticket: BotTicket, signal?: AbortSignal): Promise<BotProbe> {
	const account = Object.keys(ticket.accounts ?? {})[0];
	if (!ticket.token || !account) return { link: 'relogin' };
	try {
		const rsp = await $fetch<{ running?: unknown }>(`${ticket.url}/api/bot/today_num`, {
			retry: 0,
			timeout: 8000,
			signal,
			headers: { 'X-Account': account, 'X-Authorization': 'Bearer ' + ticket.token }
		});
		return { link: 'ok', running: typeof rsp?.running === 'boolean' ? rsp.running : undefined };
	} catch (e) {
		const err = e as FetchError;
		const status = err.response?.status ?? err.status;
		if (status === 401) return { link: 'relogin' };
		return { link: 'offline' };
	}
}
