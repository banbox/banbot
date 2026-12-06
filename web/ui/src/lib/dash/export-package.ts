// 部署包导出对话框用到的纯函数：请求体构造、表单校验、体积格式化、状态归一。

export type PackageOs = 'linux' | 'windows';
export type PackageArch = 'amd64' | 'arm64';
export type PackageRole = 'read' | 'trade' | 'admin';

export type ExportCaptcha = 'pow' | 'turnstile' | 'none';

export interface ExportForm {
  os: PackageOs;
  arch: PackageArch;
  serverHost: string;
  port: string;
  username: string;
  role: PackageRole;
  includeSecrets: boolean;
  /** 登录验证码方案：内置工作量证明（默认）、Cloudflare Turnstile、不启用 */
  captcha: ExportCaptcha;
  tsSiteKey: string;
  tsSecretKey: string;
}

export type ExportFormErrors = Partial<Record<'port' | 'username' | 'turnstile', 'port' | 'username' | 'both'>>;

export function defaultExportForm(): ExportForm {
  return {
    os: 'linux', arch: 'amd64', serverHost: '', port: '8000', username: 'bot', role: 'trade',
    includeSecrets: false, captcha: 'pow', tsSiteKey: '', tsSecretKey: '',
  };
}

export function parsePort(text: string): number | null {
  const t = text.trim();
  if (!/^\d{1,5}$/.test(t)) return null;
  const n = Number(t);
  return n >= 1 && n <= 65535 ? n : null;
}

export function validateExportForm(form: ExportForm): ExportFormErrors {
  const errors: ExportFormErrors = {};
  if (parsePort(form.port) === null) errors.port = 'port';
  if (!form.username.trim() || /\s/.test(form.username.trim())) errors.username = 'username';
  // 只有选了 Turnstile 才需要两个密钥，其余方案忽略这两个输入框
  if (form.captcha === 'turnstile' && (!form.tsSiteKey.trim() || !form.tsSecretKey.trim())) errors.turnstile = 'both';
  return errors;
}

/** 构造 POST /api/dev/deploy_package 的请求体；调用前应先通过 validateExportForm。 */
export function buildExportRequest(form: ExportForm): Record<string, unknown> {
  const body: Record<string, unknown> = {
    os: form.os,
    arch: form.arch,
    port: parsePort(form.port) ?? 8000,
    username: form.username.trim() || 'bot',
    role: form.role,
    include_secrets: form.includeSecrets,
    captcha: form.captcha,
  };
  const host = form.serverHost.trim();
  if (host) body.server_host = host;
  const site = form.tsSiteKey.trim(), secret = form.tsSecretKey.trim();
  if (form.captcha === 'turnstile' && site && secret) body.turnstile = { site_key: site, secret_key: secret };
  return body;
}

export function fmtBytes(n: number | undefined | null): string {
  if (!n || n < 0 || !Number.isFinite(n)) return '';
  const units = ['B', 'KB', 'MB', 'GB'];
  let v = n, i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${i === 0 ? v : v.toFixed(v >= 100 ? 0 : 1)} ${units[i]}`;
}

export type BuildState = 'building' | 'ready' | 'failed';
export interface BuildStatus {
  state: BuildState;
  progress: number;
  message: string;
  error: string;
  cancelled: boolean;
  fileName: string;
  size: number;
  downloadUrl: string;
}

/** 把状态接口的 data 归一成稳定结构；未知 state 按构建中处理，进度限制在 0 到 1。 */
export function normalizeBuildStatus(raw: unknown): BuildStatus {
  const r = (raw && typeof raw === 'object' ? raw : {}) as Record<string, unknown>;
  const state: BuildState = r.state === 'ready' || r.state === 'failed' ? r.state : 'building';
  const p = Number(r.progress);
  const error = typeof r.error === 'string' ? r.error : '';
  return {
    state,
    progress: Number.isFinite(p) ? Math.min(1, Math.max(0, p)) : 0,
    message: typeof r.message === 'string' ? r.message : '',
    error,
    cancelled: state === 'failed' && error === 'cancelled',
    fileName: typeof r.file_name === 'string' ? r.file_name : '',
    size: Number(r.size) > 0 ? Number(r.size) : 0,
    downloadUrl: typeof r.download_url === 'string' ? r.download_url : '',
  };
}

/** 下载地址是相对路径时拼上开发端后端地址（开发模式前端与后端不同源）。 */
export function resolveDownloadUrl(apiHost: string, url: string): string {
  if (!url) return '';
  if (/^https?:\/\//i.test(url)) return url;
  return `${apiHost.replace(/\/+$/, '')}${url.startsWith('/') ? '' : '/'}${url}`;
}

/** 关闭前是否需要二次确认：构建中，或访问密钥既没复制也没开始下载。 */
export function closeNeedsConfirm(s: { hasAccess: boolean; building: boolean; keyCopied: boolean; downloaded: boolean }): 'building' | 'key' | null {
  if (s.building) return 'building';
  if (s.hasAccess && !s.keyCopied && !s.downloaded) return 'key';
  return null;
}
