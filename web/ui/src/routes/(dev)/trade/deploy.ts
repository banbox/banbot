export type Source = 'strategy' | 'backtest' | 'trial';
export type Environment = 'prod' | 'test';

export type Options = {
  strategies: string[];
  revision: string;
  paper_accounts: string[];
  live_accounts: string[];
};

export type Check = {
  area: 'config' | 'data' | 'account';
  code: string;
  status: 'pass' | 'warn' | 'fail';
};

export type Preview = { id: string; checks: Check[]; config: string; can_start: boolean };
export type LivePreview = { diff: string; checks: Check[] };

export type Run = {
  id: string;
  account: string;
  status: 'starting' | 'running' | 'stopping' | 'stopped' | 'exited' | 'failed';
  log: string;
  error?: string;
  lifecycle?: { current: { events?: { kind: string; result: string; at_ms?: number }[] } | null };
  dash_url?: string;
  exit_code?: number;
};

export function preselection(params: Pick<URLSearchParams, 'get'>) {
  const strategy = params.get('strategy') ?? '';
  const trial = params.get('trial') ?? '';
  const optimization = params.get('optimization');
  const task = params.get('task_id') ?? params.get('id');
  const source = params.get('source') ?? (trial || optimization ? 'trial' : task ? 'backtest' : 'strategy');
  if (source === 'trial') return { source, strategy: '', taskId: taskId(optimization ?? task), trial } as const;
  if (source === 'backtest') return { source, strategy: '', taskId: taskId(task), trial: '' } as const;
  return { source: 'strategy', strategy, taskId: undefined, trial: '' } as const;
}

function taskId(value: string | null) {
  const id = Number(value);
  return value && /^\d+$/.test(value) && Number.isSafeInteger(id) && id > 0 ? id : undefined;
}

export function previewRequest(
  source: Source,
  selection: { strategy: string; revision?: string; taskId?: number; trial: string },
  account: string,
  port?: number
) {
  if (!account || port === undefined || !Number.isInteger(port) || port < 1024 || port > 65535) return;
  const target = { account, port };
  if (source === 'strategy') {
    if (!selection.strategy) return;
    return { ...target, source, strategy: selection.strategy, revision: selection.revision || undefined };
  }
  if (!Number.isSafeInteger(selection.taskId) || !selection.taskId || selection.taskId < 1) return;
  if (source === 'backtest') return { ...target, source, task_id: selection.taskId };
  if (selection.trial) return { ...target, source, task_id: selection.taskId, trial: selection.trial };
}

export const canStop = (status: Run['status']) => status === 'starting' || status === 'running';
export const isActive = (status: Run['status']) => canStop(status) || status === 'stopping';

export function dashboardHref(value?: string) {
  if (!value || /[\\\s]/.test(value)) return;
  if (value.startsWith('/') && !value.startsWith('//')) return value;
  try {
    const url = new URL(value);
    if (url.protocol === 'http:' || url.protocol === 'https:') return value;
  } catch {
    return;
  }
}
