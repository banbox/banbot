// 连接 AI 页的纯函数：请求体、路径、倒计时、状态与错误映射。不依赖网络和界面，便于单测。

export type Level = 'read' | 'operate' | 'trade';
export const CLIENT_IDS = [
	'claude-code',
	'codex',
	'cursor',
	'claude-desktop',
	'vscode',
	'gemini-cli',
	'windsurf',
	'generic'
] as const;
export type ClientId = (typeof CLIENT_IDS)[number];
export const CLIENT_NAMES: Record<Exclude<ClientId, 'generic'>, string> = {
	'claude-code': 'Claude Code',
	codex: 'Codex',
	cursor: 'Cursor',
	'claude-desktop': 'Claude Desktop',
	vscode: 'VS Code',
	'gemini-cli': 'Gemini CLI',
	windsurf: 'Windsurf'
};
/** 研究端不提供“可交易”：交易类操作只存在于实盘端。 */
export function levelsFor(live: boolean): Level[] {
	return live ? ['read', 'operate', 'trade'] : ['read', 'operate'];
}

export type CodeForm = {
	level: Level;
	client: ClientId;
	lang: string;
	label?: string;
	baseUrl?: string;
	password?: string;
};

export function connectPaths(live: boolean) {
	const base = live ? '/connect' : '/dev/connect';
	return { code: `${base}/code`, tokens: `${base}/tokens`, revoke: `${base}/revoke` };
}

/** 请求体：password / base_url 仅实盘端发送；空字符串不发送。 */
export function codeBody(live: boolean, form: CodeForm): Record<string, unknown> {
	const body: Record<string, unknown> = {
		level: form.level,
		client: form.client,
		lang: form.lang.toLowerCase().startsWith('zh') ? 'zh' : 'en'
	};
	const label = form.label?.trim();
	if (label) body.label = label;
	if (live) {
		const base = form.baseUrl?.trim();
		if (base) body.base_url = base;
		body.password = form.password ?? '';
	}
	return body;
}

export type CodeResult = {
	code: string;
	expiresAt: number;
	level: string;
	role: string;
	client: string;
	serverName: string;
	url: string;
	prompt: string;
};

/** 校验并转换创建连接码的响应；缺少一句话或过期时间时视为无效。 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export function parseCode(raw: any): CodeResult | undefined {
	if (!raw || typeof raw !== 'object' || typeof raw.prompt !== 'string' || !raw.prompt)
		return undefined;
	const expiresAt = Date.parse(String(raw.expires_at));
	if (!Number.isFinite(expiresAt)) return undefined;
	return {
		code: String(raw.code ?? ''),
		expiresAt,
		level: String(raw.level ?? ''),
		role: String(raw.role ?? ''),
		client: String(raw.client ?? ''),
		serverName: String(raw.server_name ?? ''),
		url: String(raw.url ?? ''),
		prompt: raw.prompt
	};
}

export function remainingSeconds(expiresAt: number, now: number): number {
	return Math.max(0, Math.ceil((expiresAt - now) / 1000));
}

/** m:ss */
export function formatCountdown(seconds: number): string {
	const s = Math.max(0, Math.floor(seconds));
	return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`;
}

export type TokenRow = {
	id: string;
	label: string;
	level: string;
	scope: string[];
	owner: string;
	created: number;
	expires: number;
	lastUsed: number | undefined;
	status: TokenStatus;
};
export type TokenStatus = 'active' | 'expired' | 'revoked';

export function tokenStatus(t: { revoked?: boolean; expired?: boolean }): TokenStatus {
	return t.revoked ? 'revoked' : t.expired ? 'expired' : 'active';
}

/** 有效的排前面，其余按创建时间从新到旧。 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export function parseTokens(raw: any): TokenRow[] {
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	const list: any[] = Array.isArray(raw?.tokens) ? raw.tokens : [];
	const rows = list
		.filter((t) => t && typeof t === 'object' && typeof t.id === 'string' && t.id)
		.map((t): TokenRow => {
			const last = t.last_used ? Date.parse(t.last_used) : NaN;
			return {
				id: t.id,
				label: String(t.label ?? ''),
				level: String(t.level ?? 'read'),
				scope: Array.isArray(t.scope) ? t.scope.map(String) : [],
				owner: String(t.owner ?? ''),
				created: Date.parse(t.created) || 0,
				expires: Date.parse(t.expires) || 0,
				lastUsed: Number.isFinite(last) ? last : undefined,
				status: tokenStatus(t)
			};
		});
	const rank = (r: TokenRow) => (r.status === 'active' ? 0 : 1);
	return rows.sort((a, b) => rank(a) - rank(b) || b.created - a.created);
}

export function hasActiveConnection(rows: TokenRow[]): boolean {
	return rows.some((r) => r.status === 'active');
}

export type ConnectErrorKind =
	'forbidden' | 'password' | 'auth' | 'rate' | 'off' | 'unavailable' | 'bad_request' | 'generic';

/** 把状态码映射成用户能读懂的错误类别；401 里带 password 的是密码错误。 */
/**
 * netio 把响应体展开到结果里：创建连接码的响应自带字符串字段 code（连接码本身），会盖掉数字状态码。
 * 数字 code 才是 HTTP 状态；字符串说明请求成功。
 */
export function statusOf(res: { code?: unknown }): number {
	return typeof res.code === 'number' ? res.code : 200;
}

/** A robot with MCP off (api_server.mcp.enable) answers its token list with `enabled: false`; an older one with 404. */
export function liveMcpOff(live: boolean, res: { code?: unknown; enabled?: unknown }): boolean {
	return live && (res.code === 404 || res.enabled === false);
}

export function connectErrorKind(code: number, msg = ''): ConnectErrorKind {
	switch (code) {
		case 400:
			return 'bad_request';
		case 401:
			return /password/i.test(msg) ? 'password' : 'auth';
		case 403:
			return 'forbidden';
		case 409:
			return 'off';
		case 429:
			return 'rate';
		case 502:
		case 503:
			return 'unavailable';
		default:
			return 'generic';
	}
}

export const HINT_KEY = 'banbot-ai-hint-dismissed';
type KV = Pick<Storage, 'getItem' | 'setItem'>;
export function hintDismissed(storage: KV | undefined, scope: string): boolean {
	try {
		return storage?.getItem(`${HINT_KEY}:${scope}`) === '1';
	} catch {
		return false;
	}
}
export function dismissHint(storage: KV | undefined, scope: string) {
	try {
		storage?.setItem(`${HINT_KEY}:${scope}`, '1');
	} catch {
		/* 存储不可用时仅本次会话生效 */
	}
}

/** 实盘端 GET /approvals 的 real_account：缺失或类型不对时返回 undefined（不判断）。 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export function realAccountOf(raw: any): boolean | undefined {
	return typeof raw?.real_account === 'boolean' ? raw.real_account : undefined;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export function killSwitchOn(raw: any): boolean {
	return raw?.on === true;
}
