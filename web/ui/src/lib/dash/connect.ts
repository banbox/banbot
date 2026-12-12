// 机器人接入的纯函数：连接码解析、地址规范化、登录错误分类、倒计时、凭证清理。
// 不依赖浏览器或 $lib 别名，可直接用 node --test 运行。

export const CONNECT_PREFIX = 'banbot-connect:';
export const CONNECT_V1 = 'banbot-connect:v1:';

export type ConnectCodeFailure = 'empty' | 'prefix' | 'version' | 'base64' | 'json' | 'fields';

export type ConnectCodeResult =
	| { ok: true; username: string; key: string; host: string }
	| { ok: false; reason: ConnectCodeFailure };

/** 规范化机器人地址：补 http://，小写主机，去掉用户信息、查询、片段与尾斜杠；无法识别返回 null。 */
export function normalizeBotUrl(raw: string | null | undefined): string | null {
	let text = (raw ?? '').trim();
	if (!text || /\s/.test(text)) return null;
	if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(text)) {
		// 排除 javascript:alert(1) 一类带其他协议却没有 // 的输入
		if (/^[a-z][a-z0-9+.-]*:(?!\d+(\/|$))/i.test(text)) return null;
		text = `http://${text}`;
	}
	let url: URL;
	try {
		url = new URL(text);
	} catch {
		return null;
	}
	if (url.protocol !== 'http:' && url.protocol !== 'https:') return null;
	if (!url.hostname) return null;
	const path = url.pathname.replace(/\/+$/, '');
	return `${url.protocol}//${url.host}${path}`;
}

/** base64url（容忍填充与标准字母表）转 UTF-8 文本；失败返回 null。 */
export function decodeBase64Url(input: string): string | null {
	const body = input.replace(/=+$/, '');
	if (!body || !/^[A-Za-z0-9_-]+$/.test(body) || body.length % 4 === 1) return null;
	try {
		const bin = atob(body.replace(/-/g, '+').replace(/_/g, '/'));
		const bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
		return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
	} catch {
		return null;
	}
}

export function encodeConnectionCode(payload: { u: string; k: string; h?: string }): string {
	const bytes = new TextEncoder().encode(JSON.stringify(payload));
	let bin = '';
	for (const b of bytes) bin += String.fromCharCode(b);
	const b64 = btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
	return CONNECT_V1 + b64;
}

/** 解析 `banbot-connect:v1:<base64url(JSON)>`。地址 h 可缺省，格式无效时按缺省处理。 */
export function parseConnectionCode(raw: string | null | undefined): ConnectCodeResult {
	const text = (raw ?? '').replace(/\s+/g, '');
	if (!text) return { ok: false, reason: 'empty' };
	if (!text.startsWith(CONNECT_PREFIX)) return { ok: false, reason: 'prefix' };
	if (!text.startsWith(CONNECT_V1)) return { ok: false, reason: 'version' };
	const json = decodeBase64Url(text.slice(CONNECT_V1.length));
	if (json === null) return { ok: false, reason: 'base64' };
	let data: unknown;
	try {
		data = JSON.parse(json);
	} catch {
		return { ok: false, reason: 'json' };
	}
	if (!data || typeof data !== 'object' || Array.isArray(data))
		return { ok: false, reason: 'json' };
	const { u, k, h } = data as Record<string, unknown>;
	if (typeof u !== 'string' || typeof k !== 'string' || !u.trim() || !k)
		return { ok: false, reason: 'fields' };
	const host = typeof h === 'string' ? (normalizeBotUrl(h) ?? '') : '';
	return { ok: true, username: u.trim(), key: k, host };
}

export type LoginErrorKind =
	| 'captcha_required'
	| 'captcha_failed'
	| 'captcha_unavailable'
	| 'rate_limited'
	| 'invalid_credentials'
	| 'unreachable'
	| 'unknown';

export interface LoginError {
	kind: LoginErrorKind;
	/** rate_limited 时需要等待的秒数 */
	retryAfter?: number;
	/** unknown 时服务器给出的原文 */
	detail?: string;
}

export const MAX_RETRY_SECONDS = 3600;
const DEFAULT_RETRY_SECONDS = 30;

function bodyText(body: unknown): string {
	if (typeof body === 'string') return body;
	if (body && typeof body === 'object') {
		const rec = body as Record<string, unknown>;
		// the shared error envelope: {"error": {"code", "field", "message"}}
		const envelope = rec.error as { message?: unknown } | undefined;
		if (envelope && typeof envelope === 'object' && typeof envelope.message === 'string') {
			return envelope.message;
		}
		for (const key of ['msg', 'message', 'error']) {
			if (typeof rec[key] === 'string') return rec[key] as string;
		}
	}
	return '';
}

/** 解析 Retry-After 响应头（只接受秒数）；无效返回 undefined。 */
export function parseRetryAfter(header: string | null | undefined): number | undefined {
	if (header == null) return undefined;
	const text = String(header).trim();
	if (!/^\d+$/.test(text)) return undefined;
	const n = Number(text);
	return n > 0 ? Math.min(n, MAX_RETRY_SECONDS) : undefined;
}

/**
 * 把登录失败的状态码、响应正文（JSON 错误信封 {"error":{message}}，也兼容纯文本和 msg）和 Retry-After 响应头映射成错误类型。
 * status 为空或 0 表示没有收到响应（网络不通、被浏览器拦截）。
 */
export function classifyLoginError(
	status: number | undefined | null,
	body: unknown,
	retryAfterHeader?: string | null
): LoginError {
	const text = bodyText(body).trim();
	if (text.includes('captcha_required')) return { kind: 'captcha_required' };
	if (text.includes('captcha_failed')) return { kind: 'captcha_failed' };
	if (text.includes('captcha_unavailable')) return { kind: 'captcha_unavailable' };
	if (status === 429 || /too many attempts/i.test(text)) {
		const fromBody = text.match(/retry after (\d+) seconds?/i);
		const secs =
			parseRetryAfter(retryAfterHeader) ??
			(fromBody ? Math.min(Number(fromBody[1]), MAX_RETRY_SECONDS) : undefined) ??
			DEFAULT_RETRY_SECONDS;
		return { kind: 'rate_limited', retryAfter: Math.max(1, secs) };
	}
	if (status === 401 || /invalid username or password/i.test(text))
		return { kind: 'invalid_credentials' };
	if (!status) return { kind: 'unreachable' };
	return { kind: 'unknown', detail: text.slice(0, 200) || undefined };
}

/** 截止时间（毫秒时间戳）距现在还剩多少整秒，不会小于 0。 */
export function retryRemaining(until: number, now: number): number {
	if (!Number.isFinite(until) || !Number.isFinite(now)) return 0;
	return Math.max(0, Math.ceil((until - now) / 1000));
}

/** 已保存的登录凭证里不应出现明文密码；返回去掉密码字段的浅拷贝。 */
export function stripTicketSecrets<T extends { password?: unknown }>(
	ticket: T
): Omit<T, 'password'> {
	const rest: Partial<T> = { ...ticket };
	delete rest.password;
	return rest as Omit<T, 'password'>;
}

/** 读到旧结构时仍可用，写回时去掉密码。返回是否有改动，便于决定是否写回。 */
export function migrateTickets<T extends { password?: unknown }>(
	tickets: T[]
): { tickets: Omit<T, 'password'>[]; changed: boolean } {
	let changed = false;
	const out = tickets.map((t) => {
		if (t && 'password' in t) changed = true;
		return stripTicketSecrets(t);
	});
	return { tickets: out, changed };
}

/** 同一机器人同一用户视为同一条凭证。地址比较忽略尾斜杠与大小写。 */
export function sameTicket(
	a: { url: string; user_name: string },
	b: { url: string; user_name: string }
): boolean {
	const key = (t: { url: string; user_name: string }) =>
		`${(normalizeBotUrl(t.url) ?? t.url).toLowerCase()}|${t.user_name}`;
	return key(a) === key(b);
}

export type CaptchaKind = 'none' | 'pow' | 'turnstile';

export interface AuthOptions {
	/** 地址能正常应答 */
	reachable: boolean;
	/** 该地址是一台带 auth_options 接口的实盘机器人（旧版本与开发端为 false） */
	isBot: boolean;
	/** 登录需要的验证码类型 */
	captcha: CaptchaKind;
	turnstile: { enabled: boolean; siteKey: string };
	pow: { enabled: boolean; maxNumber: number };
}

export const NO_AUTH_OPTIONS: AuthOptions = {
	reachable: false,
	isBot: false,
	captcha: 'none',
	turnstile: { enabled: false, siteKey: '' },
	pow: { enabled: false, maxNumber: 0 }
};

/**
 * 解析 GET /api/auth_options 的应答体。
 * 新版本有 captcha 字段（none|pow|turnstile）；旧版本只有 turnstile，按 turnstile.enabled 判断。
 * 不是对象，或既没有 captcha 也没有 turnstile 字段，说明不是实盘机器人（isBot 为 false）。
 */
export function parseAuthOptions(body: unknown): AuthOptions {
	const out = { ...NO_AUTH_OPTIONS, reachable: true };
	if (!body || typeof body !== 'object' || Array.isArray(body)) return out;
	const rec = body as Record<string, unknown>;
	if (!('captcha' in rec) && !('turnstile' in rec)) return out;
	const obj = (v: unknown) =>
		v && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, unknown>) : {};
	const t = obj(rec.turnstile),
		p = obj(rec.pow);
	const siteKey = typeof t.site_key === 'string' ? t.site_key : '';
	const maxRaw = typeof p.max_number === 'number' ? p.max_number : Number.NaN;
	const maxNumber = Number.isInteger(maxRaw) && maxRaw >= 0 ? maxRaw : 300000;
	let captcha: CaptchaKind;
	if (rec.captcha === 'pow') captcha = p.enabled === false ? 'none' : 'pow';
	else if (rec.captcha === 'turnstile') captcha = siteKey ? 'turnstile' : 'none';
	else if (rec.captcha === 'none') captcha = 'none';
	else captcha = t.enabled === true && siteKey ? 'turnstile' : 'none';
	return {
		reachable: true,
		isBot: true,
		captcha,
		turnstile: { enabled: captcha === 'turnstile', siteKey },
		pow: { enabled: captcha === 'pow', maxNumber }
	};
}

/** 登录请求体：按验证码类型带 pow_token 或 turnstile_token，没有凭据就都不带。 */
export function buildLoginBody(
	username: string,
	password: string,
	proof?: { pow?: string; turnstile?: string }
): Record<string, string> {
	const body: Record<string, string> = { username, password };
	if (proof?.pow) body.pow_token = proof.pow;
	else if (proof?.turnstile) body.turnstile_token = proof.turnstile;
	return body;
}
